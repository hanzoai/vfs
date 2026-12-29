// Package modeldist implements content-addressed decentralized model
// distribution and provenance verification on top of hanzoai/vfs backends
// (HIP-1350). Zero second disk format; zero new go.mod dependencies.
package modeldist

import (
	"crypto/mldsa"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/zeebo/blake3"
	"hanzo.ai/vfs/pkg/backend"
)

const (
	DefaultChunkSize = 4 << 20 // 4 MiB chunks (512 chunks per 2 GiB model)
	chunkDomain      = "hanzo-modeldist-chunk-v1:"
	manifestDomain   = "hanzo-modeldist-manifest-v1:"
	manifestContext  = "hanzo-modeldist-manifest-v1"
	rotateContext    = "hanzo-modeldist-key-rotation-v1"
	revokeContext    = "hanzo-modeldist-revocation-v1"
)

// DefaultMLDSAParams returns the default post-quantum FIPS 204 parameter set
// (ML-DSA-65, NIST Security Level 3) used for manifest signing, key rotation,
// and revocation.
func DefaultMLDSAParams() mldsa.Parameters {
	return mldsa.MLDSA65()
}

// ParseMLDSAParameters resolves a FIPS 204 parameter set name.
func ParseMLDSAParameters(name string) (mldsa.Parameters, error) {
	switch name {
	case "ML-DSA-44":
		return mldsa.MLDSA44(), nil
	case "ML-DSA-65":
		return mldsa.MLDSA65(), nil
	case "ML-DSA-87":
		return mldsa.MLDSA87(), nil
	default:
		return mldsa.Parameters{}, fmt.Errorf("%w: unsupported ML-DSA algorithm %q", ErrSignatureInvalid, name)
	}
}

type AssetKind string

const (
	KindZenWeights       AssetKind = "zen-weights"
	KindGGUFVariant      AssetKind = "gguf-variant"
	KindAdapter          AssetKind = "adapter"
	KindTokenizer        AssetKind = "tokenizer"
	KindExecutionProfile AssetKind = "execution-profile"
)

var validKinds = map[AssetKind]bool{
	KindZenWeights: true, KindGGUFVariant: true, KindAdapter: true,
	KindTokenizer: true, KindExecutionProfile: true,
}

var (
	ErrManifestInvalid   = errors.New("modeldist: invalid manifest")
	ErrSignatureInvalid  = errors.New("modeldist: invalid manifest signature")
	ErrKeyUntrusted      = errors.New("modeldist: untrusted signing key")
	ErrKeyRevoked        = errors.New("modeldist: signing key revoked")
	ErrManifestRevoked   = errors.New("modeldist: manifest CID revoked")
	ErrVersionDowngrade  = errors.New("modeldist: version downgrade rejected")
	ErrEpochRollback     = errors.New("modeldist: monotonic epoch rollback rejected")
	ErrLicenseDisallowed = errors.New("modeldist: license disallowed by policy")
	ErrChunkCorrupt      = errors.New("modeldist: chunk digest or size mismatch")
	ErrPathUnsafe        = errors.New("modeldist: unsafe artifact path")
	ErrAllMirrorsFailed  = errors.New("modeldist: all mirrors failed or quarantined")
)

type ChunkRef struct {
	CID  string `json:"cid"`
	Size int64  `json:"size"`
}

type Artifact struct {
	Path   string     `json:"path"`
	Kind   AssetKind  `json:"kind"`
	Size   int64      `json:"size"`
	Digest string     `json:"digest"`
	Chunks []ChunkRef `json:"chunks"`
}

type Manifest struct {
	Schema    string     `json:"schema"`
	ModelID   string     `json:"model_id"`
	Version   string     `json:"version"`
	Epoch     uint64     `json:"epoch"`
	License   string     `json:"license"`
	ParentCID string     `json:"parent_cid,omitempty"`
	Artifacts []Artifact `json:"artifacts"`
}

type Signature struct {
	KeyID string `json:"key_id"`
	Alg   string `json:"alg"`
	Sig   string `json:"sig"`
}

type SignedManifest struct {
	CID        string      `json:"cid"`
	Manifest   Manifest    `json:"manifest"`
	Signatures []Signature `json:"signatures"`
}

// KeyRotation describes a post-quantum ML-DSA trust-root key rotation that
// retires OldKeyID and installs NewKeyID with NewPublicKey.
type KeyRotation struct {
	Schema       string `json:"schema"`
	OldKeyID     string `json:"old_key_id"`
	NewKeyID     string `json:"new_key_id"`
	NewKeyAlg    string `json:"new_key_alg"`
	NewPublicKey string `json:"new_public_key"`
	Epoch        uint64 `json:"epoch"`
}

// SignedKeyRotation carries an ML-DSA signature authenticating a KeyRotation.
type SignedKeyRotation struct {
	Rotation  KeyRotation `json:"rotation"`
	Signature Signature   `json:"signature"`
}

// Revocation describes an ML-DSA authenticated revocation of a signing key
// and/or a specific manifest CID.
type Revocation struct {
	Schema      string `json:"schema"`
	TargetKeyID string `json:"target_key_id,omitempty"`
	TargetCID   string `json:"target_cid,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Epoch       uint64 `json:"epoch"`
}

// SignedRevocation carries an ML-DSA signature authenticating a Revocation.
type SignedRevocation struct {
	Revocation Revocation `json:"revocation"`
	Signature  Signature  `json:"signature"`
}

func ChunkCID(data []byte) string {
	h := blake3.New()
	_, _ = h.Write([]byte(chunkDomain))
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

func (m Manifest) ManifestCID() (string, []byte, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return "", nil, err
	}
	h := blake3.New()
	_, _ = h.Write([]byte(manifestDomain))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), raw, nil
}

func validObjectKey(prefix, cid string, baseErr error) (string, error) {
	if len(cid) != 64 {
		return "", fmt.Errorf("%w: bad cid length %d", baseErr, len(cid))
	}
	k := prefix + cid[:2] + "/" + cid
	if err := backend.ValidKey(k); err != nil {
		return "", fmt.Errorf("%w: %v", baseErr, err)
	}
	return k, nil
}

func ChunkKey(cid string) (string, error)    { return validObjectKey("model/chunk/", cid, ErrChunkCorrupt) }
func ManifestKey(cid string) (string, error) { return validObjectKey("model/manifest/", cid, ErrManifestInvalid) }

func signBytes(keyID string, priv *mldsa.PrivateKey, payload []byte, ctx string) (Signature, error) {
	if priv == nil || keyID == "" {
		return Signature{}, fmt.Errorf("%w: missing signing key", ErrSignatureInvalid)
	}
	sig, err := priv.Sign(nil, payload, &mldsa.Options{Context: ctx})
	if err != nil {
		return Signature{}, fmt.Errorf("%w: %v", ErrSignatureInvalid, err)
	}
	return Signature{
		KeyID: keyID,
		Alg:   priv.PublicKey().Parameters().String(),
		Sig:   hex.EncodeToString(sig),
	}, nil
}

// Sign signs m using FIPS 204 ML-DSA with domain-separated context binding.
func Sign(m Manifest, keyID string, priv *mldsa.PrivateKey) (*SignedManifest, error) {
	if err := ValidateManifest(m); err != nil {
		return nil, err
	}
	cid, raw, err := m.ManifestCID()
	if err != nil {
		return nil, err
	}
	sig, err := signBytes(keyID, priv, raw, manifestContext)
	if err != nil {
		return nil, err
	}
	return &SignedManifest{
		CID:        cid,
		Manifest:   m,
		Signatures: []Signature{sig},
	}, nil
}

// SignKeyRotation creates an ML-DSA signed key-rotation record retiring oldID
// and installing newID -> newPub.
func SignKeyRotation(oldID, newID string, newPub *mldsa.PublicKey, epoch uint64, signerKeyID string, signerPriv *mldsa.PrivateKey) (*SignedKeyRotation, error) {
	if oldID == "" || newID == "" || oldID == newID || newPub == nil {
		return nil, fmt.Errorf("%w: invalid key rotation parameters", ErrManifestInvalid)
	}
	rot := KeyRotation{
		Schema:       "hanzo.modeldist.rotate/v1",
		OldKeyID:     oldID,
		NewKeyID:     newID,
		NewKeyAlg:    newPub.Parameters().String(),
		NewPublicKey: hex.EncodeToString(newPub.Bytes()),
		Epoch:        epoch,
	}
	raw, err := json.Marshal(rot)
	if err != nil {
		return nil, err
	}
	sig, err := signBytes(signerKeyID, signerPriv, raw, rotateContext)
	if err != nil {
		return nil, err
	}
	return &SignedKeyRotation{Rotation: rot, Signature: sig}, nil
}

// SignRevocation creates an ML-DSA signed revocation record targeting a signing
// key, a manifest CID, or both.
func SignRevocation(targetKeyID, targetCID, reason string, epoch uint64, signerKeyID string, signerPriv *mldsa.PrivateKey) (*SignedRevocation, error) {
	if targetKeyID == "" && targetCID == "" {
		return nil, fmt.Errorf("%w: revocation requires target key or manifest CID", ErrManifestInvalid)
	}
	rev := Revocation{
		Schema:      "hanzo.modeldist.revoke/v1",
		TargetKeyID: targetKeyID,
		TargetCID:   targetCID,
		Reason:      reason,
		Epoch:       epoch,
	}
	raw, err := json.Marshal(rev)
	if err != nil {
		return nil, err
	}
	sig, err := signBytes(signerKeyID, signerPriv, raw, revokeContext)
	if err != nil {
		return nil, err
	}
	return &SignedRevocation{Revocation: rev, Signature: sig}, nil
}

func ValidateManifest(m Manifest) error {
	if m.Schema != "hanzo.modeldist/v1" || m.ModelID == "" || m.License == "" || len(m.Artifacts) == 0 {
		return fmt.Errorf("%w: missing required fields", ErrManifestInvalid)
	}
	if _, err := parseSemVer(m.Version); err != nil {
		return fmt.Errorf("%w: %v", ErrManifestInvalid, err)
	}
	seen := make(map[string]bool, len(m.Artifacts))
	for _, a := range m.Artifacts {
		if err := ValidateRelPath(a.Path); err != nil {
			return err
		}
		if seen[a.Path] || !validKinds[a.Kind] {
			return fmt.Errorf("%w: duplicate path or invalid kind %q", ErrManifestInvalid, a.Path)
		}
		seen[a.Path] = true
		var sum int64
		for _, c := range a.Chunks {
			if c.Size <= 0 || len(c.CID) != 64 {
				return fmt.Errorf("%w: invalid chunk ref in %q", ErrManifestInvalid, a.Path)
			}
			sum += c.Size
		}
		if sum != a.Size {
			return fmt.Errorf("%w: artifact %q size %d != chunk sum %d", ErrManifestInvalid, a.Path, a.Size, sum)
		}
	}
	return nil
}

func ValidateRelPath(p string) error {
	if p == "" || strings.HasPrefix(p, "/") || strings.ContainsRune(p, '\\') || strings.ContainsRune(p, 0) {
		return fmt.Errorf("%w: %q", ErrPathUnsafe, p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, ":") {
			return fmt.Errorf("%w: bad segment %q in %q", ErrPathUnsafe, seg, p)
		}
	}
	return nil
}

type LicensePolicy struct {
	Allowed map[string]bool
	Denied  map[string]bool
}

func DefaultLicensePolicy() LicensePolicy {
	return LicensePolicy{
		Allowed: map[string]bool{"Apache-2.0": true, "MIT": true, "BSD-3-Clause": true, "CC-BY-4.0": true},
		Denied:  map[string]bool{"Proprietary": true},
	}
}

func (p LicensePolicy) Check(spdx string) error {
	if p.Denied[spdx] || (len(p.Allowed) > 0 && !p.Allowed[spdx]) {
		return fmt.Errorf("%w: %q", ErrLicenseDisallowed, spdx)
	}
	return nil
}

type TrustStore struct {
	mu            sync.RWMutex
	keys          map[string]*mldsa.PublicKey
	revokedKeys   map[string]bool
	revokedCIDs   map[string]bool
	minVersion    map[string]string
	minEpoch      map[string]uint64
	Policy        LicensePolicy
	MinSignatures int
}

func NewTrustStore() *TrustStore {
	return &TrustStore{
		keys: make(map[string]*mldsa.PublicKey), revokedKeys: make(map[string]bool),
		revokedCIDs: make(map[string]bool), minVersion: make(map[string]string),
		minEpoch: make(map[string]uint64), Policy: DefaultLicensePolicy(), MinSignatures: 1,
	}
}

func (t *TrustStore) AddKey(id string, pub *mldsa.PublicKey) {
	if id == "" || pub == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.keys[id] = pub
}

func (t *TrustStore) RotateKey(oldID, newID string, newPub *mldsa.PublicKey) {
	if newID == "" || newPub == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.keys, oldID)
	t.revokedKeys[oldID] = true
	t.keys[newID] = newPub
}

func (t *TrustStore) RevokeKey(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.keys, id)
	t.revokedKeys[id] = true
}

func (t *TrustStore) RevokeManifest(cid string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.revokedCIDs[cid] = true
}

func (t *TrustStore) verifySigLocked(s Signature, payload []byte, ctx string) error {
	if t.revokedKeys[s.KeyID] {
		return fmt.Errorf("%w: %s", ErrKeyRevoked, s.KeyID)
	}
	pub, ok := t.keys[s.KeyID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrKeyUntrusted, s.KeyID)
	}
	params := pub.Parameters()
	if s.Alg != params.String() {
		return fmt.Errorf("%w: key %s alg %q != %q", ErrSignatureInvalid, s.KeyID, s.Alg, params.String())
	}
	sigBytes, err := hex.DecodeString(s.Sig)
	if err != nil || len(sigBytes) != params.SignatureSize() {
		return fmt.Errorf("%w: key %s malformed signature", ErrSignatureInvalid, s.KeyID)
	}
	if err := mldsa.Verify(pub, payload, sigBytes, &mldsa.Options{Context: ctx}); err != nil {
		return fmt.Errorf("%w: key %s: %v", ErrSignatureInvalid, s.KeyID, err)
	}
	return nil
}

// ApplyKeyRotation verifies an ML-DSA signed key-rotation record against the
// current trust store, retires OldKeyID, and installs NewKeyID.
func (t *TrustStore) ApplyKeyRotation(sr *SignedKeyRotation) error {
	if sr == nil || sr.Rotation.Schema != "hanzo.modeldist.rotate/v1" ||
		sr.Rotation.OldKeyID == "" || sr.Rotation.NewKeyID == "" ||
		sr.Rotation.OldKeyID == sr.Rotation.NewKeyID {
		return fmt.Errorf("%w: invalid key rotation record", ErrManifestInvalid)
	}
	params, err := ParseMLDSAParameters(sr.Rotation.NewKeyAlg)
	if err != nil {
		return err
	}
	pubBytes, err := hex.DecodeString(sr.Rotation.NewPublicKey)
	if err != nil {
		return fmt.Errorf("%w: invalid new public key hex", ErrManifestInvalid)
	}
	newPub, err := mldsa.NewPublicKey(params, pubBytes)
	if err != nil {
		return fmt.Errorf("%w: invalid new ML-DSA public key: %v", ErrManifestInvalid, err)
	}
	raw, err := json.Marshal(sr.Rotation)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.verifySigLocked(sr.Signature, raw, rotateContext); err != nil {
		return err
	}
	if t.revokedKeys[sr.Rotation.NewKeyID] {
		return fmt.Errorf("%w: cannot rotate to previously revoked key %s", ErrKeyRevoked, sr.Rotation.NewKeyID)
	}
	delete(t.keys, sr.Rotation.OldKeyID)
	t.revokedKeys[sr.Rotation.OldKeyID] = true
	t.keys[sr.Rotation.NewKeyID] = newPub
	return nil
}

// ApplyRevocation verifies an ML-DSA signed revocation record against the
// current trust store and revokes the target key and/or manifest CID.
func (t *TrustStore) ApplyRevocation(sr *SignedRevocation) error {
	if sr == nil || sr.Revocation.Schema != "hanzo.modeldist.revoke/v1" ||
		(sr.Revocation.TargetKeyID == "" && sr.Revocation.TargetCID == "") {
		return fmt.Errorf("%w: invalid revocation record", ErrManifestInvalid)
	}
	raw, err := json.Marshal(sr.Revocation)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.verifySigLocked(sr.Signature, raw, revokeContext); err != nil {
		return err
	}
	if sr.Revocation.TargetKeyID != "" {
		delete(t.keys, sr.Revocation.TargetKeyID)
		t.revokedKeys[sr.Revocation.TargetKeyID] = true
	}
	if sr.Revocation.TargetCID != "" {
		t.revokedCIDs[sr.Revocation.TargetCID] = true
	}
	return nil
}

func (t *TrustStore) SetFloor(modelID, minVer string, minEpoch uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.minVersion[modelID] = minVer
	t.minEpoch[modelID] = minEpoch
}

func (t *TrustStore) Verify(sm *SignedManifest, expectedCID string) error {
	if sm == nil {
		return ErrManifestInvalid
	}
	if err := ValidateManifest(sm.Manifest); err != nil {
		return err
	}
	cid, raw, err := sm.Manifest.ManifestCID()
	if err != nil {
		return err
	}
	if sm.CID != cid || (expectedCID != "" && expectedCID != cid) {
		return fmt.Errorf("%w: manifest CID mismatch", ErrManifestInvalid)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.revokedCIDs[cid] {
		return fmt.Errorf("%w: %s", ErrManifestRevoked, cid)
	}
	if err := t.Policy.Check(sm.Manifest.License); err != nil {
		return err
	}
	if floor := t.minVersion[sm.Manifest.ModelID]; floor != "" {
		cmp, err := CompareSemVer(sm.Manifest.Version, floor)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrManifestInvalid, err)
		}
		if cmp < 0 {
			return fmt.Errorf("%w: %s < %s", ErrVersionDowngrade, sm.Manifest.Version, floor)
		}
	}
	if floorEpoch, ok := t.minEpoch[sm.Manifest.ModelID]; ok && sm.Manifest.Epoch < floorEpoch {
		return fmt.Errorf("%w: epoch %d < %d", ErrEpochRollback, sm.Manifest.Epoch, floorEpoch)
	}
	validSigs := 0
	seen := make(map[string]bool)
	for _, s := range sm.Signatures {
		if seen[s.KeyID] {
			continue
		}
		if err := t.verifySigLocked(s, raw, manifestContext); err != nil {
			return err
		}
		seen[s.KeyID] = true
		validSigs++
	}
	if need := max(1, t.MinSignatures); validSigs < need {
		return fmt.Errorf("%w: got %d sigs, need %d", ErrSignatureInvalid, validSigs, need)
	}
	return nil
}

type semVer struct {
	major, minor, patch int
	pre                 string
}

func parseSemVer(s string) (semVer, error) {
	if i := strings.IndexByte(s, '+'); i >= 0 {
		s = s[:i]
	}
	var pre string
	if i := strings.IndexByte(s, '-'); i >= 0 {
		pre, s = s[i+1:], s[:i]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semVer{}, fmt.Errorf("invalid semver %q", s)
	}
	maj, e1 := strconv.Atoi(parts[0])
	min, e2 := strconv.Atoi(parts[1])
	pat, e3 := strconv.Atoi(parts[2])
	if e1 != nil || e2 != nil || e3 != nil || maj < 0 || min < 0 || pat < 0 {
		return semVer{}, fmt.Errorf("invalid semver %q", s)
	}
	return semVer{maj, min, pat, pre}, nil
}

func CompareSemVer(a, b string) (int, error) {
	va, err := parseSemVer(a)
	if err != nil {
		return 0, err
	}
	vb, err := parseSemVer(b)
	if err != nil {
		return 0, err
	}
	for _, p := range [][2]int{{va.major, vb.major}, {va.minor, vb.minor}, {va.patch, vb.patch}} {
		if p[0] < p[1] {
			return -1, nil
		}
		if p[0] > p[1] {
			return 1, nil
		}
	}
	if va.pre == vb.pre {
		return 0, nil
	}
	if va.pre == "" {
		return 1, nil
	}
	if vb.pre == "" {
		return -1, nil
	}
	return strings.Compare(va.pre, vb.pre), nil
}
