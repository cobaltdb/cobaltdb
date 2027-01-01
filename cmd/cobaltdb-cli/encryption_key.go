package main

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// openOptionsWithEncryptionKey returns *engine.Options with Security.EncryptionKey
// populated if -encryption-key-file or COBALTDB_ENCRYPTION_KEY_FILE is set,
// or (nil, nil) when no encryption key file is configured.
func openOptionsWithEncryptionKey() (*engine.Options, error) {
	encKeyPath := strings.TrimSpace(flagEncryptionKeyFile)
	if encKeyPath == "" {
		encKeyPath = strings.TrimSpace(os.Getenv("COBALTDB_ENCRYPTION_KEY_FILE"))
	}
	if encKeyPath == "" {
		return nil, nil
	}
	key, err := loadEncryptionKeyFile(encKeyPath)
	if err != nil {
		return nil, err
	}
	return &engine.Options{Security: engine.Security{EncryptionKey: key}}, nil
}

// loadEncryptionKeyFile reads a 256-bit (32-byte) database encryption key from
// path, accepting either raw 32 bytes or 64 hexadecimal characters (with
// optional surrounding whitespace).
func loadEncryptionKeyFile(path string) ([]byte, error) {
	raw, err := os.ReadFile(path) // #nosec G304 G703 -- operator-supplied key file path.
	if err != nil {
		return nil, err
	}
	if len(raw) == 32 {
		return raw, nil
	}
	trimmed := strings.TrimSpace(string(bytes.TrimSpace(raw)))
	if len(trimmed) == 64 {
		decoded, err := hex.DecodeString(trimmed)
		if err != nil {
			return nil, fmt.Errorf("invalid hex encryption key in %s: %w", path, err)
		}
		return decoded, nil
	}
	return nil, fmt.Errorf("encryption key file %s must contain 32 raw bytes or 64 hex characters (got %d bytes)", path, len(raw))
}
