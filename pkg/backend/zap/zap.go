// Package zap implements backend.Backend over the native HanzoS3Object ZAP
// RPC service (zero HTTP, zero XML, zero AWS SDK).
//
// URL schemes:
//
//	zap+pq://host:18901/bucket/prefix?ca=/etc/hanzo/pki/ca.crt&cert=...&key=...
//	s3+zap://host:18901/bucket/prefix?ca=/etc/hanzo/pki/ca.crt&cert=...&key=...
//	zap://bucket/prefix?endpoint=host:18901[&ca=...][&cert=...][&key=...][&insecure=1]
//
// zap+pq:// and s3+zap:// unconditionally enforce strict Pure-PQ TLS 1.3
// (MLKEM1024 + FIPS 204 ML-DSA certificates, verified against explicit ca=
// RootCAs; insecure=1 and InsecureSkipVerify are forbidden). Both authority-
// addressed (scheme://host:port/bucket/prefix) and query-addressed
// (scheme://bucket/prefix?endpoint=host:port) forms are accepted on zap+pq://
// and s3+zap://.
//
// Credentials are never accepted in the URL userinfo. Optional S3 credentials
// are read from AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN
// (falling back to S3_ACCESS_KEY / S3_SECRET_KEY) and carried in rpc.Call.Cap;
// callers calling New/NewContext pass them explicitly in Config.
package zap

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	objectwire "hanzo.ai/s3/s3/wire/object"
	"zap-proto.io/go/rpc"
	"zap-proto.io/go/transport"

	"hanzo.ai/vfs/pkg/backend"
)

func init() {
	backend.Register("zap", openZAP)
	backend.Register("zap+pq", openZAPPurePQ)
	backend.Register("s3+zap", openS3ZAP)
}

const (
	// multipartPartSize splits unconditional writes above MaxSinglePutBytes
	// into parts that each fit comfortably inside transport's 64 MiB frame cap.
	multipartPartSize = 16 << 20
	listPageSize      = 1000
	defaultZAPPort    = "18901"
	defaultDialTimout = 15 * time.Second
	maxLanes          = 64
)

// Config names a bucket and prefix on a HanzoS3Object ZAP endpoint.
type Config struct {
	Endpoint       string // host:port of the HanzoS3Object ZAP service (e.g. s3-ha.zt:18901)
	Bucket         string
	Prefix         string               // key prefix inside the bucket (validated with backend.ValidPrefix)
	Insecure       bool                 // plaintext TCP for loopback/tests only (refused when PurePQ is true)
	PurePQ         bool                 // enforce strict Pure-PQ TLS 1.3 (MLKEM1024 + ML-DSA + explicit RootCAs)
	TLSConfig      *tls.Config          // optional base TLS config; InsecureSkipVerify is always refused
	CAFile         string               // PEM path for trusted root CA(s)
	CertFile       string               // PEM path for mTLS client certificate
	KeyFile        string               // PEM path for mTLS client private key
	ServerName     string               // optional TLS SNI override (defaults to host from Endpoint)
	AccessKey      string               // optional S3 access key carried in rpc.Call.Cap
	SecretKey      string               // optional S3 secret key carried in rpc.Call.Cap
	SessionToken   string               // optional S3 session token carried in rpc.Call.Cap
	Lanes          int                  // striped persistent connections (<=1 uses one multiplexed conn)
	DialTimeout    time.Duration        // dial timeout when ctx has no deadline (default 15s)
	RequestTimeout time.Duration        // optional per-RPC timeout when ctx has no deadline
	Retry          *backend.RetryConfig // optional retry wrapper for transient network/S3 errors
}

type zapBackend struct {
	cfg    Config
	tlsCfg *tls.Config
	cap    []byte
	bucket string
	prefix string
	desc   string

	mu     sync.RWMutex
	conn   transport.Conn
	closed bool

	closeOnce sync.Once
	closeErr  error
}

// New dials endpoint with context.Background and returns a backend.Backend
// speaking HanzoS3Object over ZAP.
func New(c Config) (backend.Backend, error) {
	return NewContext(context.Background(), c)
}

// NewContext dials endpoint bound to ctx and returns a backend.Backend speaking
// HanzoS3Object over ZAP.
func NewContext(ctx context.Context, c Config) (backend.Backend, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.Endpoint == "" || c.Bucket == "" {
		return nil, fmt.Errorf("zap backend: endpoint and bucket are required")
	}
	if err := backend.ValidPrefix(c.Prefix); err != nil {
		return nil, fmt.Errorf("zap backend: %w", err)
	}
	if c.PurePQ && c.Insecure {
		return nil, fmt.Errorf("zap backend: insecure plaintext is forbidden in Pure-PQ mode")
	}
	if c.Lanes > maxLanes {
		return nil, fmt.Errorf("zap backend: lanes %d exceeds maximum %d", c.Lanes, maxLanes)
	}
	var (
		tlsCfg *tls.Config
		err    error
	)
	if !c.Insecure {
		tlsCfg, err = buildTLSConfig(c)
		if err != nil {
			return nil, err
		}
	}
	conn, err := dialConn(ctx, c, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("zap backend: dial %s: %w", c.Endpoint, err)
	}
	var capBytes []byte
	if c.AccessKey != "" || c.SecretKey != "" || c.SessionToken != "" {
		capBytes = objectwire.NewAuthCapability(objectwire.AuthCapabilityInput{
			AccessKey:    c.AccessKey,
			SecretKey:    c.SecretKey,
			SessionToken: c.SessionToken,
		})
	}
	var be backend.Backend = &zapBackend{
		cfg:    c,
		tlsCfg: tlsCfg,
		cap:    capBytes,
		bucket: c.Bucket,
		prefix: c.Prefix,
		desc:   "zap://" + c.Bucket + "/" + c.Prefix,
		conn:   conn,
	}
	if c.Retry != nil {
		be = backend.WithRetry(be, *c.Retry)
	}
	return be, nil
}

func buildTLSConfig(c Config) (*tls.Config, error) {
	if c.TLSConfig != nil && c.TLSConfig.InsecureSkipVerify {
		return nil, fmt.Errorf("zap backend: InsecureSkipVerify is forbidden; configure ca/RootCAs")
	}
	var base *tls.Config
	if c.TLSConfig != nil {
		base = c.TLSConfig.Clone()
	} else {
		base = &tls.Config{}
	}
	base.InsecureSkipVerify = false
	base.MinVersion = tls.VersionTLS13
	base.MaxVersion = tls.VersionTLS13

	if c.CAFile != "" {
		pemBytes, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("zap backend: read ca %q: %w", c.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("zap backend: ca %q contains no valid PEM certificates", c.CAFile)
		}
		base.RootCAs = pool
	}
	if (c.CertFile != "") != (c.KeyFile != "") {
		return nil, fmt.Errorf("zap backend: cert and key must both be provided")
	}
	if c.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("zap backend: load client keypair: %w", err)
		}
		if cert.Leaf == nil && len(cert.Certificate) > 0 {
			if leaf, perr := x509.ParseCertificate(cert.Certificate[0]); perr == nil {
				cert.Leaf = leaf
			}
		}
		base.Certificates = append(base.Certificates, cert)
	}
	if base.ServerName == "" {
		if c.ServerName != "" {
			base.ServerName = c.ServerName
		} else if host, _, err := net.SplitHostPort(c.Endpoint); err == nil && host != "" {
			base.ServerName = host
		}
	}
	if c.PurePQ {
		if base.RootCAs == nil {
			return nil, fmt.Errorf("zap backend: ca/RootCAs is required for Pure-PQ TLS (fail-closed)")
		}
		base.SessionTicketsDisabled = true
		return transport.PurePQTLSConfig(base), nil
	}
	return transport.PQTLSConfig(base), nil
}

func dialConn(ctx context.Context, c Config, tlsCfg *tls.Config) (transport.Conn, error) {
	dialCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := c.DialTimeout
		if timeout <= 0 {
			timeout = defaultDialTimout
		}
		dialCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	if c.Insecure {
		if c.PurePQ {
			return nil, fmt.Errorf("zap backend: insecure plaintext is forbidden in Pure-PQ mode")
		}
		if c.Lanes > 1 {
			return transport.DialStriped("tcp", c.Endpoint, c.Lanes)
		}
		return transport.Dial("tcp", c.Endpoint)
	}

	var (
		conn transport.Conn
		err  error
	)
	if c.PurePQ {
		if c.Lanes > 1 {
			conn, err = transport.DialContextStripedPurePQ(dialCtx, "tcp", c.Endpoint, tlsCfg, c.Lanes)
		} else {
			conn, err = transport.DialContextPurePQ(dialCtx, "tcp", c.Endpoint, tlsCfg)
		}
		if err != nil {
			return nil, err
		}
		if err := transport.VerifyPurePQTLSState(conn.TLS()); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return conn, nil
	}

	if c.Lanes > 1 {
		conn, err = dialContextStripedTLS(dialCtx, c.Endpoint, tlsCfg, c.Lanes)
	} else {
		conn, err = transport.DialContextTLS(dialCtx, "tcp", c.Endpoint, tlsCfg)
	}
	if err != nil {
		return nil, err
	}
	if err := transport.VerifyPQTLSState(conn.TLS()); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func dialContextStripedTLS(ctx context.Context, addr string, cfg *tls.Config, lanes int) (transport.Conn, error) {
	conns := make([]transport.Conn, lanes)
	errs := make([]error, lanes)
	var wg sync.WaitGroup
	wg.Add(lanes)
	for i := range lanes {
		go func(i int) {
			defer wg.Done()
			conns[i], errs[i] = transport.DialContextTLS(ctx, "tcp", addr, cfg)
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			for _, c := range conns {
				if c != nil {
					_ = c.Close()
				}
			}
			return nil, err
		}
	}
	return transport.NewStripedConn(conns...), nil
}

func openZAP(ctx context.Context, u *url.URL) (backend.Backend, error) {
	cfg, err := parseURL(u, false)
	if err != nil {
		return nil, err
	}
	return NewContext(ctx, cfg)
}

func openZAPPurePQ(ctx context.Context, u *url.URL) (backend.Backend, error) {
	cfg, err := parseURL(u, true)
	if err != nil {
		return nil, err
	}
	return NewContext(ctx, cfg)
}

func openS3ZAP(ctx context.Context, u *url.URL) (backend.Backend, error) {
	cfg, err := parseURL(u, true)
	if err != nil {
		return nil, err
	}
	return NewContext(ctx, cfg)
}

func parseURL(u *url.URL, forcePurePQ bool) (Config, error) {
	if u.User != nil {
		return Config{}, fmt.Errorf("zap backend: a credential in the URL is refused; use the environment or zap.New")
	}
	q := u.Query()
	endpoint := q.Get("endpoint")
	var bucket, prefix string

	switch {
	case endpoint != "":
		if u.Host == "" {
			return Config{}, fmt.Errorf("zap backend: missing bucket")
		}
		bucket = u.Host
		prefix = strings.TrimPrefix(u.Path, "/")
	case forcePurePQ:
		if u.Host == "" {
			return Config{}, fmt.Errorf("zap backend: missing endpoint host")
		}
		endpoint = u.Host
		if u.Port() == "" {
			endpoint = net.JoinHostPort(u.Hostname(), defaultZAPPort)
		}
		trimmed := strings.TrimPrefix(u.Path, "/")
		var ok bool
		bucket, prefix, ok = strings.Cut(trimmed, "/")
		if !ok {
			bucket = trimmed
			prefix = ""
		}
		if bucket == "" {
			return Config{}, fmt.Errorf("zap backend: missing bucket")
		}
	default:
		if u.Host == "" {
			return Config{}, fmt.Errorf("zap backend: missing bucket")
		}
		return Config{}, fmt.Errorf("zap backend: missing endpoint query parameter")
	}

	if err := backend.ValidPrefix(prefix); err != nil {
		return Config{}, fmt.Errorf("zap backend: %w", err)
	}
	insecure := q.Get("insecure") == "1" || strings.EqualFold(q.Get("insecure"), "true")
	purePQ := forcePurePQ || q.Get("pure_pq") == "1" || strings.EqualFold(q.Get("pure_pq"), "true")
	if purePQ && insecure {
		return Config{}, fmt.Errorf("zap backend: insecure=1 is forbidden for %s://", u.Scheme)
	}

	var lanes int
	if rawLanes := q.Get("lanes"); rawLanes != "" {
		n, err := strconv.Atoi(rawLanes)
		if err != nil || n < 1 || n > maxLanes {
			return Config{}, fmt.Errorf("zap backend: invalid lanes %q (want 1..%d)", rawLanes, maxLanes)
		}
		lanes = n
	}
	var reqTimeout time.Duration
	if rawTimeout := q.Get("timeout"); rawTimeout != "" {
		d, err := time.ParseDuration(rawTimeout)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("zap backend: invalid timeout %q", rawTimeout)
		}
		reqTimeout = d
	}

	accessKey := os.Getenv("AWS_ACCESS_KEY_ID")
	secretKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	sessionToken := os.Getenv("AWS_SESSION_TOKEN")
	if accessKey == "" && secretKey == "" {
		accessKey = os.Getenv("S3_ACCESS_KEY")
		secretKey = os.Getenv("S3_SECRET_KEY")
	}

	return Config{
		Endpoint:       endpoint,
		Bucket:         bucket,
		Prefix:         prefix,
		Insecure:       insecure,
		PurePQ:         purePQ,
		CAFile:         q.Get("ca"),
		CertFile:       q.Get("cert"),
		KeyFile:        q.Get("key"),
		ServerName:     q.Get("server_name"),
		AccessKey:      accessKey,
		SecretKey:      secretKey,
		SessionToken:   sessionToken,
		Lanes:          lanes,
		RequestTimeout: reqTimeout,
	}, nil
}

func (z *zapBackend) k(key string) string {
	if z.prefix == "" {
		return key
	}
	return z.prefix + "/" + key
}

func (z *zapBackend) activeConn(ctx context.Context) (transport.Conn, error) {
	z.mu.RLock()
	if z.closed {
		z.mu.RUnlock()
		return nil, transport.ErrClosed
	}
	if z.conn != nil && !z.conn.IsClosed() {
		c := z.conn
		z.mu.RUnlock()
		return c, nil
	}
	z.mu.RUnlock()

	z.mu.Lock()
	defer z.mu.Unlock()
	if z.closed {
		return nil, transport.ErrClosed
	}
	if z.conn != nil && !z.conn.IsClosed() {
		return z.conn, nil
	}
	nc, err := dialConn(ctx, z.cfg, z.tlsCfg)
	if err != nil {
		return nil, err
	}
	z.conn = nc
	return nc, nil
}

type transientZAPError struct{ err error }

func (e transientZAPError) Error() string   { return e.err.Error() }
func (e transientZAPError) Unwrap() error   { return e.err }
func (e transientZAPError) Temporary() bool { return true }

func classifyTransient(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, transport.ErrClosed) {
		return transientZAPError{err: err}
	}
	if code, status, ok := s3ErrorCode(err); ok {
		if status == 429 || (status >= 500 && status <= 599) ||
			code == "SlowDown" || code == "ServiceUnavailable" ||
			code == "InternalError" || code == "RequestTimeout" {
			return transientZAPError{err: err}
		}
	}
	return err
}

func (z *zapBackend) call(ctx context.Context, method uint32, name string, payload []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	callCtx := ctx
	var cancel context.CancelFunc
	if z.cfg.RequestTimeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			callCtx, cancel = context.WithTimeout(ctx, z.cfg.RequestTimeout)
			defer cancel()
		}
	}
	conn, err := z.activeConn(callCtx)
	if err != nil {
		return nil, err
	}
	req := rpc.Call{
		Method:    method,
		PromiseID: conn.NextPromiseID(),
		Target:    rpc.NoTarget,
		Cap:       z.cap,
		Payload:   payload,
	}
	resp, err := transport.CallDirect(callCtx, conn, req)
	if err != nil {
		return nil, classifyTransient(err)
	}
	if resp.Status != rpc.StatusOK {
		return nil, classifyTransient(&objectwire.RPCError{Method: name, Status: resp.Status, Body: string(resp.Body)})
	}
	return resp.Body, nil
}

func s3ErrorCode(err error) (code string, status uint32, ok bool) {
	var rpcErr *objectwire.RPCError
	if !errors.As(err, &rpcErr) {
		return "", 0, false
	}
	body := strings.TrimSpace(rpcErr.Body)
	if strings.HasPrefix(body, "[S3:") {
		if end := strings.IndexByte(body, ']'); end > 4 {
			return body[4:end], rpcErr.Status, true
		}
	}
	return "", rpcErr.Status, true
}

func mapNotFound(err error, key string) error {
	if err == nil {
		return nil
	}
	if code, status, ok := s3ErrorCode(err); ok {
		if code == "NoSuchKey" || code == "NoSuchBucket" || code == "NotFound" || status == rpc.StatusNotFound {
			return fmt.Errorf("%w: %s", backend.ErrNotFound, key)
		}
	}
	return err
}

func mapGetError(err error, key string, max int64) error {
	if err == nil {
		return nil
	}
	if code, status, ok := s3ErrorCode(err); ok {
		switch {
		case code == "EntityTooLarge" || status == 413:
			return fmt.Errorf("%w: %s is larger than %d bytes", backend.ErrTooLarge, key, max)
		case code == "NoSuchKey" || code == "NoSuchBucket" || code == "NotFound" || status == rpc.StatusNotFound:
			return fmt.Errorf("%w: %s", backend.ErrNotFound, key)
		}
	}
	return err
}

func mapConditionalError(err error, key string, dataLen int, missingIsConflict bool) error {
	if err == nil {
		return nil
	}
	if code, status, ok := s3ErrorCode(err); ok {
		switch {
		case code == "EntityTooLarge" || status == 413:
			return fmt.Errorf("%w: conditional write of %d bytes to %s exceeds single-request limit", backend.ErrTooLarge, dataLen, key)
		case code == "PreconditionFailed" || code == "ConditionalRequestConflict" || status == 412 || status == 409:
			return fmt.Errorf("%w: %s", backend.ErrConflict, key)
		case missingIsConflict && (code == "NoSuchKey" || status == rpc.StatusNotFound):
			return fmt.Errorf("%w: %s is absent", backend.ErrConflict, key)
		}
	}
	return err
}

func (z *zapBackend) Get(ctx context.Context, key string, max int64) ([]byte, backend.Version, error) {
	if max < 0 {
		return nil, "", fmt.Errorf("zap backend: negative max_bytes %d", max)
	}
	req := objectwire.NewGetObjectRequest(objectwire.GetObjectRequestInput{
		Bucket:      z.bucket,
		Key:         z.k(key),
		HasMaxBytes: max != backend.Unbounded,
		MaxBytes:    max,
	})
	body, err := z.call(ctx, objectwire.HanzoS3ObjectGetObjectOrdinal, "GetObject", req)
	if err != nil {
		return nil, "", mapGetError(err, key, max)
	}
	resp, err := objectwire.WrapGetObjectResponse(body)
	if err != nil {
		return nil, "", err
	}
	if resp.Size() > max || int64(len(resp.Data())) > max {
		return nil, "", fmt.Errorf("%w: %s is larger than %d bytes", backend.ErrTooLarge, key, max)
	}
	data := resp.Data()
	out := make([]byte, len(data))
	copy(out, data)
	return out, backend.Version(strings.Clone(resp.Etag())), nil
}

func (z *zapBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if off < 0 || n < 0 {
		return nil, fmt.Errorf("zap backend: invalid range %d+%d for %s", off, n, key)
	}
	if n == 0 {
		size, err := z.Stat(ctx, key)
		if err != nil {
			return nil, err
		}
		if off > size {
			return nil, fmt.Errorf("zap backend: range %d+0 past end of %s (%d bytes)", off, key, size)
		}
		return []byte{}, nil
	}
	if off > math.MaxInt64-n {
		return nil, fmt.Errorf("zap backend: range %d+%d overflows for %s", off, n, key)
	}
	req := objectwire.NewGetObjectRequest(objectwire.GetObjectRequestInput{
		Bucket:     z.bucket,
		Key:        z.k(key),
		HasRange:   true,
		RangeStart: off,
		RangeEnd:   off + n - 1,
		ExactRange: true,
	})
	body, err := z.call(ctx, objectwire.HanzoS3ObjectGetObjectOrdinal, "GetObject", req)
	if err != nil {
		return nil, mapNotFound(err, key)
	}
	resp, err := objectwire.WrapGetObjectResponse(body)
	if err != nil {
		return nil, err
	}
	data := resp.Data()
	if int64(len(data)) != n {
		return nil, fmt.Errorf("zap backend: range %d+%d of %s returned %d bytes", off, n, key, len(data))
	}
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

func (z *zapBackend) Put(ctx context.Context, key string, data []byte) error {
	if int64(len(data)) <= objectwire.MaxSinglePutBytes {
		req := objectwire.NewPutObjectRequest(objectwire.PutObjectRequestInput{
			Bucket:      z.bucket,
			Key:         z.k(key),
			Data:        data,
			ContentType: "application/octet-stream",
		})
		_, err := z.call(ctx, objectwire.HanzoS3ObjectPutObjectOrdinal, "PutObject", req)
		return err
	}
	return z.putMultipart(ctx, key, data)
}

func (z *zapBackend) putMultipart(ctx context.Context, key string, data []byte) error {
	fullKey := z.k(key)
	createReq := objectwire.NewCreateMultipartUploadRequest(objectwire.CreateMultipartUploadRequestInput{
		Bucket:      z.bucket,
		Key:         fullKey,
		ContentType: "application/octet-stream",
	})
	createBody, err := z.call(ctx, objectwire.HanzoS3ObjectCreateMultipartUploadOrdinal, "CreateMultipartUpload", createReq)
	if err != nil {
		return err
	}
	createResp, err := objectwire.WrapCreateMultipartUploadResponse(createBody)
	if err != nil {
		return err
	}
	uploadID := strings.Clone(createResp.UploadId())
	abort := func() {
		abortReq := objectwire.NewAbortMultipartUploadRequest(objectwire.AbortMultipartUploadRequestInput{
			Bucket:   z.bucket,
			Key:      fullKey,
			UploadId: uploadID,
		})
		_, _ = z.call(context.Background(), objectwire.HanzoS3ObjectAbortMultipartUploadOrdinal, "AbortMultipartUpload", abortReq)
	}

	var parts []objectwire.CompletedPartInput
	var partNo uint32 = 1
	for off := 0; off < len(data); off += multipartPartSize {
		end := off + multipartPartSize
		if end > len(data) {
			end = len(data)
		}
		upReq := objectwire.NewUploadPartRequest(objectwire.UploadPartRequestInput{
			Bucket:     z.bucket,
			Key:        fullKey,
			UploadId:   uploadID,
			PartNumber: partNo,
			Data:       data[off:end],
		})
		upBody, err := z.call(ctx, objectwire.HanzoS3ObjectUploadPartOrdinal, "UploadPart", upReq)
		if err != nil {
			abort()
			return err
		}
		upResp, err := objectwire.WrapUploadPartResponse(upBody)
		if err != nil {
			abort()
			return err
		}
		parts = append(parts, objectwire.CompletedPartInput{
			PartNumber: partNo,
			Etag:       strings.Clone(upResp.Etag()),
		})
		partNo++
	}

	doneReq := objectwire.NewCompleteMultipartUploadRequest(objectwire.CompleteMultipartUploadRequestInput{
		Bucket:   z.bucket,
		Key:      fullKey,
		UploadId: uploadID,
		Parts:    parts,
	})
	if _, err := z.call(ctx, objectwire.HanzoS3ObjectCompleteMultipartUploadOrdinal, "CompleteMultipartUpload", doneReq); err != nil {
		abort()
		return err
	}
	return nil
}

func tooLarge(key string, n int) error {
	return fmt.Errorf("%w: a conditional write of %d bytes to %s exceeds the %d bytes one ZAP frame carries", backend.ErrTooLarge, n, key, objectwire.MaxSinglePutBytes)
}

func (z *zapBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (backend.Version, error) {
	if int64(len(data)) > objectwire.MaxSinglePutBytes {
		return "", tooLarge(key, len(data))
	}
	req := objectwire.NewPutObjectRequest(objectwire.PutObjectRequestInput{
		Bucket:      z.bucket,
		Key:         z.k(key),
		Data:        data,
		ContentType: "application/octet-stream",
		IfNoneMatch: "*",
	})
	body, err := z.call(ctx, objectwire.HanzoS3ObjectPutObjectOrdinal, "PutObject", req)
	if err != nil {
		return "", mapConditionalError(err, key, len(data), false)
	}
	resp, err := objectwire.WrapPutObjectResponse(body)
	if err != nil {
		return "", err
	}
	return backend.Version(strings.Clone(resp.Etag())), nil
}

func (z *zapBackend) PutIfVersion(ctx context.Context, key string, data []byte, v backend.Version) (backend.Version, error) {
	if int64(len(data)) > objectwire.MaxSinglePutBytes {
		return "", tooLarge(key, len(data))
	}
	req := objectwire.NewPutObjectRequest(objectwire.PutObjectRequestInput{
		Bucket:      z.bucket,
		Key:         z.k(key),
		Data:        data,
		ContentType: "application/octet-stream",
		IfMatch:     string(v),
	})
	body, err := z.call(ctx, objectwire.HanzoS3ObjectPutObjectOrdinal, "PutObject", req)
	if err != nil {
		return "", mapConditionalError(err, key, len(data), true)
	}
	resp, err := objectwire.WrapPutObjectResponse(body)
	if err != nil {
		return "", err
	}
	return backend.Version(strings.Clone(resp.Etag())), nil
}

func (z *zapBackend) Delete(ctx context.Context, key string) error {
	req := objectwire.NewDeleteObjectRequest(objectwire.DeleteObjectRequestInput{
		Bucket: z.bucket,
		Key:    z.k(key),
	})
	_, err := z.call(ctx, objectwire.HanzoS3ObjectDeleteObjectOrdinal, "DeleteObject", req)
	if err != nil {
		if errors.Is(mapNotFound(err, key), backend.ErrNotFound) {
			if code, _, ok := s3ErrorCode(err); ok && code == "NoSuchKey" {
				return nil
			}
		}
		return err
	}
	return nil
}

func (z *zapBackend) List(ctx context.Context, prefix string) (<-chan backend.Object, <-chan error) {
	objs := make(chan backend.Object, 256)
	errCh := make(chan error, 1)
	go func() {
		defer close(objs)
		defer close(errCh)
		fullPrefix := z.k(prefix)
		strip := ""
		if z.prefix != "" {
			strip = z.prefix + "/"
		}
		marker := ""
		for {
			if err := ctx.Err(); err != nil {
				errCh <- err
				return
			}
			req := objectwire.NewListObjectsRequest(objectwire.ListObjectsRequestInput{
				Bucket:  z.bucket,
				Prefix:  fullPrefix,
				Marker:  marker,
				MaxKeys: listPageSize,
			})
			body, err := z.call(ctx, objectwire.HanzoS3ObjectListObjectsOrdinal, "ListObjects", req)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := objectwire.WrapListObjectsResponse(body)
			if err != nil {
				errCh <- err
				return
			}
			ol := resp.Objects()
			for i := 0; i < ol.Length(); i++ {
				o := objectwire.ObjectInfoFromObject(ol.ObjectAt(i))
				k := strings.Clone(o.Key())
				if strip != "" {
					k = strings.TrimPrefix(k, strip)
				}
				var mod time.Time
				if ns := o.LastModifiedUnixNs(); ns > 0 {
					mod = time.Unix(0, ns).UTC()
				} else if sec := o.LastModifiedUnix(); sec > 0 {
					mod = time.Unix(sec, 0).UTC()
				}
				select {
				case <-ctx.Done():
					errCh <- ctx.Err()
					return
				case objs <- backend.Object{Key: k, Size: o.Size(), Modified: mod}:
				}
			}
			if !resp.IsTruncated() {
				return
			}
			next := strings.Clone(resp.NextMarker())
			if next == "" || next <= marker {
				return
			}
			marker = next
		}
	}()
	return objs, errCh
}

func (z *zapBackend) Stat(ctx context.Context, key string) (int64, error) {
	req := objectwire.NewStatObjectRequest(objectwire.StatObjectRequestInput{
		Bucket: z.bucket,
		Key:    z.k(key),
	})
	body, err := z.call(ctx, objectwire.HanzoS3ObjectStatObjectOrdinal, "StatObject", req)
	if err != nil {
		return 0, mapNotFound(err, key)
	}
	resp, err := objectwire.WrapStatObjectResponse(body)
	if err != nil {
		return 0, err
	}
	return resp.Size(), nil
}

func (z *zapBackend) Close() error {
	z.closeOnce.Do(func() {
		z.mu.Lock()
		z.closed = true
		c := z.conn
		z.conn = nil
		z.mu.Unlock()
		if c != nil {
			z.closeErr = c.Close()
		}
	})
	return z.closeErr
}

func (z *zapBackend) String() string { return z.desc }

// TLSState returns the underlying TLS connection state, or nil on plaintext.
func (z *zapBackend) TLSState() *tls.ConnectionState {
	z.mu.RLock()
	c := z.conn
	z.mu.RUnlock()
	if c == nil {
		return nil
	}
	return c.TLS()
}

// VerifyPurePQ verifies that the underlying connection negotiated 100% Pure-PQ
// TLS 1.3 (MLKEM1024 + FIPS 204 ML-DSA certificates).
func (z *zapBackend) VerifyPurePQ() error {
	return transport.VerifyPurePQTLSState(z.TLSState())
}

var _ backend.Backend = (*zapBackend)(nil)
