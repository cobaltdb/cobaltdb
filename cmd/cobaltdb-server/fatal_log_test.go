package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	cblogger "github.com/cobaltdb/cobaltdb/pkg/logger"
)

// Startup failures and warnings logged through the standard library used
// to go out at INFO, so operators alerting on ERROR/WARN missed a server
// that failed to start and the auth/TLS warnings.
func TestStdlibLinesKeepTheirLevel(t *testing.T) {
	oldGlobal := cblogger.GetGlobalLogger()
	oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
	oldStdlib := stdlibLogger.Load()
	t.Cleanup(func() {
		cblogger.SetGlobalLogger(oldGlobal)
		log.SetOutput(oldWriter)
		log.SetFlags(oldFlags)
		log.SetPrefix(oldPrefix)
		stdlibLogger.Store(oldStdlib)
	})
	var out bytes.Buffer
	configureServerLogging(cblogger.JSONFormat, &out)
	log.Println("WARNING: Authentication is enabled but TLS is disabled.")
	log.Printf("[SECURITY WARNING] Authentication is disabled")
	log.Printf("ERROR: database close error: x")
	log.Printf("Data directory: /x")
	errorf("Wire server error: %v", errors.New("boom"))
	var exited int
	exitProcess = func(code int) { exited = code }
	t.Cleanup(func() { exitProcess = os.Exit })
	fatalf("Failed to open database: %v", errors.New("decryption failed"))
	if exited != 1 {
		t.Fatalf("fatalf exited with %d", exited)
	}
	want := []string{"WARN", "WARN", "ERROR", "INFO", "ERROR", "ERROR"}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != len(want) {
		t.Fatalf("%d lines, want %d:\n%s", len(lines), len(want), out.String())
	}
	for i, line := range lines {
		var e struct {
			Level     string `json:"level"`
			Component string `json:"component"`
		}
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("line %d: %v: %s", i, err, line)
		}
		if e.Level != want[i] || e.Component != "stdlib" {
			t.Errorf("line %d logged at %s by %q, want %s by stdlib: %s", i, e.Level, e.Component, want[i], line)
		}
	}
}

// A server whose database fails to open logs the failure at ERROR and
// exits 1.
func TestServerFailedOpenLogsError(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and starts the server subprocess")
	}
	dir := t.TempDir()
	binary := filepath.Join(dir, "cobaltdb-server")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build server: %v\n%s", err, out)
	}
	data := filepath.Join(dir, "data")
	// The database file is a directory: the open fails.
	if err := os.MkdirAll(filepath.Join(data, "cobalt.cb"), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-data", data, "-mysql=false", "-health-server=false", "-auth=false", "-addr=127.0.0.1:0")
	cmd.Env = append(os.Environ(), "COBALTDB_LOG_FORMAT=json")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("server exit: %v\n%s", err, out)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		var e struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
		}
		if json.Unmarshal([]byte(line), &e) != nil || !strings.HasPrefix(e.Msg, "Failed to open database") {
			continue
		}
		if e.Level != "ERROR" {
			t.Fatalf("the failed open logged at %s: %s", e.Level, line)
		}
		return
	}
	t.Fatalf("no failed-open line:\n%s", out)
}
