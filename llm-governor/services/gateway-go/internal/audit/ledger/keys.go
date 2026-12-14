package ledger

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ErrUnknownKeyID is returned when a checkpoint or anchor names a key_id that
// is absent from the verification keyring.
var ErrUnknownKeyID = errors.New("ledger: unknown key_id")

// Signer holds an Ed25519 private key and its public key id. Private key bytes
// are never persisted in the database or logged.
type Signer struct {
	PrivateKey ed25519.PrivateKey
	PublicKey  ed25519.PublicKey
	KeyID      string
}

// KeyIDForPublicKey derives a stable key id from an Ed25519 public key.
func KeyIDForPublicKey(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// NewSigner builds a Signer from a 32-byte seed or 64-byte private key.
func NewSigner(raw []byte, keyID string) (Signer, error) {
	var priv ed25519.PrivateKey
	switch len(raw) {
	case ed25519.SeedSize:
		priv = ed25519.NewKeyFromSeed(raw)
	case ed25519.PrivateKeySize:
		priv = ed25519.PrivateKey(append([]byte(nil), raw...))
	default:
		return Signer{}, fmt.Errorf("ledger: private key must be 32 or 64 bytes, got %d", len(raw))
	}
	pub := priv.Public().(ed25519.PublicKey)
	if strings.TrimSpace(keyID) == "" {
		keyID = KeyIDForPublicKey(pub)
	}
	return Signer{PrivateKey: priv, PublicKey: pub, KeyID: keyID}, nil
}

// GenerateSigner creates a fresh Ed25519 keypair.
func GenerateSigner(keyID string) (Signer, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return Signer{}, err
	}
	if strings.TrimSpace(keyID) == "" {
		keyID = KeyIDForPublicKey(pub)
	}
	return Signer{PrivateKey: priv, PublicKey: pub, KeyID: keyID}, nil
}

// Sign signs a message with the signer's private key.
func (s Signer) Sign(message []byte) []byte {
	return ed25519.Sign(s.PrivateKey, message)
}

// SaveSignerFile writes the private key (base64) to path with 0600 permissions.
func SaveSignerFile(path string, s Signer) error {
	if len(s.PrivateKey) != ed25519.PrivateKeySize {
		return errors.New("ledger: invalid signer private key")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	encoded := base64.StdEncoding.EncodeToString(s.PrivateKey)
	return os.WriteFile(path, []byte(encoded+"\n"), 0o600)
}

// LoadSignerFromFile loads an Ed25519 private key from a file. Supported
// encodings are base64/hex raw 32-byte seed or 64-byte key, or JSON with
// private_key/key_id fields. The file contents are never logged.
func LoadSignerFromFile(path, keyID string) (Signer, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Signer{}, fmt.Errorf("ledger: read signing key: %w", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if strings.HasPrefix(trimmed, "{") {
		var doc struct {
			KeyID      string `json:"key_id"`
			PrivateKey string `json:"private_key"`
		}
		if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
			return Signer{}, fmt.Errorf("ledger: parse signing key JSON: %w", err)
		}
		if strings.TrimSpace(keyID) == "" {
			keyID = doc.KeyID
		}
		trimmed = doc.PrivateKey
	}
	raw, err := decodeKeyString(trimmed)
	if err != nil {
		return Signer{}, fmt.Errorf("ledger: decode signing key: %w", err)
	}
	return NewSigner(raw, keyID)
}

func decodeKeyString(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "0x")
	if raw, err := base64.StdEncoding.DecodeString(s); err == nil && (len(raw) == ed25519.SeedSize || len(raw) == ed25519.PrivateKeySize) {
		return raw, nil
	}
	if raw, err := base64.RawStdEncoding.DecodeString(s); err == nil && (len(raw) == ed25519.SeedSize || len(raw) == ed25519.PrivateKeySize) {
		return raw, nil
	}
	if raw, err := hex.DecodeString(s); err == nil && (len(raw) == ed25519.SeedSize || len(raw) == ed25519.PrivateKeySize) {
		return raw, nil
	}
	return nil, errors.New("unrecognized key encoding")
}

// Keyring maps key ids to Ed25519 public keys for rotation-aware verification.
type Keyring struct {
	keys map[string]ed25519.PublicKey
}

// NewKeyring returns an empty keyring.
func NewKeyring() *Keyring {
	return &Keyring{keys: make(map[string]ed25519.PublicKey)}
}

// Add register a public key under keyID.
func (k *Keyring) Add(keyID string, pub ed25519.PublicKey) error {
	if k == nil {
		return errors.New("ledger: nil keyring")
	}
	keyID = strings.TrimSpace(keyID)
	if keyID == "" {
		keyID = KeyIDForPublicKey(pub)
	}
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("ledger: public key must be %d bytes", ed25519.PublicKeySize)
	}
	if k.keys == nil {
		k.keys = make(map[string]ed25519.PublicKey)
	}
	k.keys[keyID] = append(ed25519.PublicKey(nil), pub...)
	return nil
}

// AddSigner registers a signer's public key.
func (k *Keyring) AddSigner(s Signer) error {
	return k.Add(s.KeyID, s.PublicKey)
}

// Verify checks an Ed25519 signature under keyID.
func (k *Keyring) Verify(keyID string, message, signature []byte) error {
	if k == nil {
		return ErrUnknownKeyID
	}
	pub, ok := k.keys[keyID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownKeyID, keyID)
	}
	if len(signature) != ed25519.SignatureSize || !ed25519.Verify(pub, message, signature) {
		return fmt.Errorf("ledger: invalid signature for key_id %s", keyID)
	}
	return nil
}

// KeyIDs returns the sorted key ids in the keyring.
func (k *Keyring) KeyIDs() []string {
	if k == nil {
		return nil
	}
	ids := make([]string, 0, len(k.keys))
	for id := range k.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// SaveKeyring writes a JSON keyring file.
func SaveKeyring(path string, k *Keyring) error {
	type keyEntry struct {
		KeyID     string `json:"key_id"`
		PublicKey string `json:"public_key"`
	}
	doc := struct {
		Keys []keyEntry `json:"keys"`
	}{}
	for _, id := range k.KeyIDs() {
		doc.Keys = append(doc.Keys, keyEntry{
			KeyID:     id,
			PublicKey: base64.StdEncoding.EncodeToString(k.keys[id]),
		})
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// LoadKeyring loads public keys from a JSON keyring file, a single public-key
// file, or a directory of public-key files.
func LoadKeyring(path string) (*Keyring, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("ledger: read keyring: %w", err)
	}
	kr := NewKeyring()
	if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err != nil {
			return nil, fmt.Errorf("ledger: read keyring dir: %w", err)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			keyID := strings.TrimSuffix(name, filepath.Ext(name))
			data, err := os.ReadFile(filepath.Join(path, name))
			if err != nil {
				return nil, fmt.Errorf("ledger: read key file: %w", err)
			}
			if err := addKeyData(kr, keyID, string(data)); err != nil {
				return nil, err
			}
		}
		return kr, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ledger: read keyring: %w", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if strings.HasPrefix(trimmed, "{") {
		var doc struct {
			KeyID     string `json:"key_id"`
			PublicKey string `json:"public_key"`
			Keys      []struct {
				KeyID     string `json:"key_id"`
				PublicKey string `json:"public_key"`
			} `json:"keys"`
		}
		if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
			return nil, fmt.Errorf("ledger: parse keyring: %w", err)
		}
		if doc.PublicKey != "" {
			if err := addPublicKeyString(kr, doc.KeyID, doc.PublicKey); err != nil {
				return nil, err
			}
		}
		for _, entry := range doc.Keys {
			if err := addPublicKeyString(kr, entry.KeyID, entry.PublicKey); err != nil {
				return nil, err
			}
		}
		if len(kr.keys) == 0 {
			return nil, errors.New("ledger: keyring contains no keys")
		}
		return kr, nil
	}
	if err := addKeyData(kr, "", trimmed); err != nil {
		return nil, err
	}
	return kr, nil
}

func addKeyData(kr *Keyring, keyID, data string) error {
	trimmed := strings.TrimSpace(data)
	if strings.HasPrefix(trimmed, "{") {
		var doc struct {
			KeyID     string `json:"key_id"`
			PublicKey string `json:"public_key"`
		}
		if jerr := json.Unmarshal([]byte(trimmed), &doc); jerr == nil && doc.PublicKey != "" {
			if keyID == "" {
				keyID = doc.KeyID
			}
			return addPublicKeyString(kr, keyID, doc.PublicKey)
		}
	}
	return addPublicKeyString(kr, keyID, trimmed)
}

func addPublicKeyString(kr *Keyring, keyID, encoded string) error {
	raw, err := decodeKeyString(encoded)
	if err != nil {
		return fmt.Errorf("ledger: decode public key: %w", err)
	}
	if len(raw) == ed25519.PrivateKeySize {
		raw = raw[ed25519.SeedSize:]
	}
	if len(raw) != ed25519.PublicKeySize {
		return fmt.Errorf("ledger: public key must be %d bytes, got %d", ed25519.PublicKeySize, len(raw))
	}
	return kr.Add(keyID, ed25519.PublicKey(raw))
}
