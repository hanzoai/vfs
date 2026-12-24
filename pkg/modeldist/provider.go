package modeldist

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"hanzo.ai/vfs/pkg/backend"
)

const MaxManifestBytes int64 = 16 << 20

// Provider serves content-addressed manifests and chunks.
type Provider interface {
	ID() string
	GetManifest(ctx context.Context, cid string) (*SignedManifest, error)
	GetChunk(ctx context.Context, cid string, maxBytes int64) ([]byte, error)
}

// WritableProvider extends Provider with content-addressed writes.
type WritableProvider interface {
	Provider
	PutManifest(ctx context.Context, sm *SignedManifest) error
	PutChunk(ctx context.Context, cid string, data []byte) error
}

type BackendProvider struct {
	id string
	be backend.Backend
}
func NewBackendProvider(id string, be backend.Backend) *BackendProvider {
	return &BackendProvider{id: id, be: be}
}
func (p *BackendProvider) ID() string { return p.id }
func (p *BackendProvider) PutManifest(ctx context.Context, sm *SignedManifest) error {
	key, err := ManifestKey(sm.CID)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(sm)
	if err != nil {
		return err
	}
	return p.be.Put(ctx, key, raw)
}
func (p *BackendProvider) GetManifest(ctx context.Context, cid string) (*SignedManifest, error) {
	key, err := ManifestKey(cid)
	if err != nil {
		return nil, err
	}
	raw, _, err := p.be.Get(ctx, key, MaxManifestBytes)
	if err != nil {
		return nil, err
	}
	var sm SignedManifest
	if err := json.Unmarshal(raw, &sm); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrManifestInvalid, err)
	}
	return &sm, nil
}
func (p *BackendProvider) PutChunk(ctx context.Context, cid string, data []byte) error {
	key, err := ChunkKey(cid)
	if err != nil {
		return err
	}
	return p.be.Put(ctx, key, data)
}
func (p *BackendProvider) GetChunk(ctx context.Context, cid string, maxBytes int64) ([]byte, error) {
	key, err := ChunkKey(cid)
	if err != nil {
		return nil, err
	}
	data, _, err := p.be.Get(ctx, key, maxBytes)
	return data, err
}

func NewMirrorHandler(p Provider) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/manifest/", func(w http.ResponseWriter, r *http.Request) {
		cid := strings.TrimPrefix(r.URL.Path, "/v1/manifest/")
		sm, err := p.GetManifest(r.Context(), cid)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(sm)
	})
	mux.HandleFunc("/v1/chunk/", func(w http.ResponseWriter, r *http.Request) {
		cid := strings.TrimPrefix(r.URL.Path, "/v1/chunk/")
		data, err := p.GetChunk(r.Context(), cid, backend.Unbounded)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
	})
	return mux
}

type HTTPProvider struct {
	id      string
	baseURL string
	client  *http.Client
}
func NewHTTPProvider(id, baseURL string, client *http.Client) *HTTPProvider {
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPProvider{
		id:      id,
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  client,
	}
}
func (p *HTTPProvider) ID() string { return p.id }
func (p *HTTPProvider) GetManifest(ctx context.Context, cid string) (*SignedManifest, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.baseURL+"/v1/manifest/"+cid, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("mirror %s: status %d", p.id, resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, backend.Past(MaxManifestBytes)))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > MaxManifestBytes {
		return nil, backend.ErrTooLarge
	}
	var sm SignedManifest
	if err := json.Unmarshal(raw, &sm); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrManifestInvalid, err)
	}
	return &sm, nil
}
func (p *HTTPProvider) GetChunk(ctx context.Context, cid string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.baseURL+"/v1/chunk/"+cid, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("mirror %s: status %d", p.id, resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, backend.Past(maxBytes)))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, backend.ErrTooLarge
	}
	return data, nil
}

type MeteredProvider struct {
	inner    Provider
	Bytes    atomic.Int64
	Requests atomic.Int64
}
func NewMeteredProvider(p Provider) *MeteredProvider { return &MeteredProvider{inner: p} }
func (m *MeteredProvider) ID() string                { return m.inner.ID() }
func (m *MeteredProvider) GetManifest(ctx context.Context, cid string) (*SignedManifest, error) {
	m.Requests.Add(1)
	return m.inner.GetManifest(ctx, cid)
}
func (m *MeteredProvider) GetChunk(ctx context.Context, cid string, maxBytes int64) ([]byte, error) {
	m.Requests.Add(1)
	b, err := m.inner.GetChunk(ctx, cid, maxBytes)
	m.Bytes.Add(int64(len(b)))
	return b, err
}
