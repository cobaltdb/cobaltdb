package main

import (
	"encoding/base64"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

type rekeyCommand struct{}

func (c *rekeyCommand) Name() string { return "rekey" }
func (c *rekeyCommand) Run(args []string, path string, inMemory bool) {
	if err := runRekeyCommand(args, path, inMemory); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Database encryption key rotated: %s\n", path)
}

func runRekeyCommand(args []string, path string, inMemory bool) error {
	fs := flag.NewFlagSet("rekey", flag.ContinueOnError)
	oldKeyFile := fs.String("old-key-file", "", "Path to current 256-bit encryption key file (raw 32 bytes, 64 hex chars, or base64)")
	newKeyFile := fs.String("new-key-file", "", "Path to new 256-bit encryption key file (raw 32 bytes, 64 hex chars, or base64)")
	useArgon2 := fs.Bool("argon2", false, "Use Argon2id key derivation instead of PBKDF2")
	pbkdf2Iters := fs.Int("pbkdf2-iters", 0, "PBKDF2 iteration count (0 = storage default)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if inMemory || path == "" || path == ":memory:" {
		return fmt.Errorf("rekey requires a disk database (-path <file>)")
	}
	if strings.TrimSpace(*oldKeyFile) == "" || strings.TrimSpace(*newKeyFile) == "" {
		return fmt.Errorf("usage: cobaltdb-cli -path <db> rekey -old-key-file <file> -new-key-file <file> [-argon2]")
	}
	oldKey, err := readEncryptionKeyFile(*oldKeyFile)
	if err != nil {
		return fmt.Errorf("old key file: %w", err)
	}
	newKey, err := readEncryptionKeyFile(*newKeyFile)
	if err != nil {
		return fmt.Errorf("new key file: %w", err)
	}
	oldCfg := &storage.EncryptionConfig{
		Enabled:     true,
		Key:         oldKey,
		UseArgon2:   *useArgon2,
		PBKDF2Iters: *pbkdf2Iters,
	}
	newCfg := &storage.EncryptionConfig{
		Enabled:     true,
		Key:         newKey,
		UseArgon2:   *useArgon2,
		PBKDF2Iters: *pbkdf2Iters,
	}
	return storage.RotateEncryptedDatabase(path, oldCfg, newCfg)
}

func readEncryptionKeyFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- operator-supplied key file path on local CLI.
	if err != nil {
		return nil, err
	}
	if len(data) == 32 {
		return data, nil
	}
	text := strings.TrimSpace(string(data))
	if len(text) == 64 {
		if raw, err := hex.DecodeString(text); err == nil && len(raw) == 32 {
			return raw, nil
		}
	}
	if raw, err := base64.StdEncoding.DecodeString(text); err == nil && len(raw) == 32 {
		return raw, nil
	}
	return nil, fmt.Errorf("expected 32 raw bytes, 64 hex characters, or base64 encoding of 32 bytes")
}
