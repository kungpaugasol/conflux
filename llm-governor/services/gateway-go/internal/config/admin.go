package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

const (
	// EnvAdminKeySHA256 lists comma-separated hex SHA-256 admin key hashes.
	EnvAdminKeySHA256 = "GATEWAY_ADMIN_KEY_SHA256"
	// EnvAdminAPIKey is an optional plaintext admin key that is hashed at load.
	EnvAdminAPIKey = "GATEWAY_ADMIN_API_KEY"
)

// AdminConfig holds admin-scope credentials. Admin keys are never tenant keys.
type AdminConfig struct {
	KeyHashes [][32]byte
}

// LoadAdmin reads admin key hashes from the environment.
func LoadAdmin() (AdminConfig, error) {
	var cfg AdminConfig
	if raw := strings.TrimSpace(getenv(EnvAdminKeySHA256, "")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			part = strings.ToLower(strings.TrimSpace(part))
			if part == "" {
				continue
			}
			decoded, err := hex.DecodeString(part)
			if err != nil || len(decoded) != sha256.Size {
				return AdminConfig{}, fmt.Errorf("invalid %s: each value must be a 64-character hex SHA-256 digest", EnvAdminKeySHA256)
			}
			var digest [32]byte
			copy(digest[:], decoded)
			cfg.KeyHashes = append(cfg.KeyHashes, digest)
		}
	}
	if raw := strings.TrimSpace(getenv(EnvAdminAPIKey, "")); raw != "" {
		cfg.KeyHashes = append(cfg.KeyHashes, sha256.Sum256([]byte(raw)))
	}
	return cfg, nil
}
