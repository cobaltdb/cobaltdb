package main

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cobaltdb.conf")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The loader used to skip unknown keys, unparsable values and a missing file,
// so a config that set encryption_enabled or audit_enabled (or misspelled
// tls_enabled) started the server with those features silently off.
func TestLoadConfigFileRejectsUnsupportedSettings(t *testing.T) {
	cases := map[string]string{
		"unknown key":       "[storage]\nencryption_enabled = true\n",
		"unknown section":   "[replication]\nlisten_addr = 127.0.0.1:9400\n",
		"bad bool":          "[server]\ntls_enabled = yes-please\n",
		"bad duration":      "[server]\nquery_timeout = soon\n",
		"bad sync mode":     "[storage]\nsync_mode = off\n",
		"non-positive size": "[storage]\ncache_size = 0\n",
		"bad auth plugin":   "[mysql]\nmysql_auth_plugin = sha256_password\n",
		"bad packet size":   "[mysql]\nmax_allowed_packet = 64M\n",
		"bad collation":     "[storage]\ndefault_collation = utf8mb4 bin\n",
		"bad checkpoint":    "[storage]\ncheckpoint_interval = 0s\n",
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := loadConfigFile(writeConfig(t, content)); err == nil {
				t.Fatalf("loadConfigFile accepted %q", content)
			}
		})
	}
	if _, err := loadConfigFile(filepath.Join(t.TempDir(), "missing.conf")); err == nil {
		t.Fatal("loadConfigFile accepted a config path that does not exist")
	}
}

func TestConfigMySQLAuthPlugin(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[mysql]\nmysql_auth_plugin = caching_sha2_password\n"))
	if err != nil {
		t.Fatal(err)
	}
	plugin := "mysql_native_password"
	applyConfigDefaults(cv, map[string]bool{}, serverFlagValues{mysqlAuthPlugin: &plugin})
	if plugin != "caching_sha2_password" {
		t.Errorf("mysql_auth_plugin from the config file: %q", plugin)
	}
}

func TestConfigMySQLMaxAllowedPacket(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[mysql]\nmax_allowed_packet = 1048576\n"))
	if err != nil {
		t.Fatal(err)
	}
	n := 64 << 20
	applyConfigDefaults(cv, map[string]bool{}, serverFlagValues{mysqlMaxPacket: &n})
	if n != 1<<20 {
		t.Errorf("max_allowed_packet from the config file: %d", n)
	}
}

func TestConfigDefaultCollation(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[storage]\ndefault_collation = utf8mb4_0900_ai_ci\n"))
	if err != nil {
		t.Fatal(err)
	}
	opts := serverEngineOptions(1024, true, 0, 0, 0, nil)
	if err := applyConfigEngineOptions(cv, opts); err != nil {
		t.Fatal(err)
	}
	if opts.DefaultCollation != "utf8mb4_0900_ai_ci" {
		t.Errorf("default_collation from the config file: %q", opts.DefaultCollation)
	}
}

func TestShippedConfigLoads(t *testing.T) {
	if _, err := loadConfigFile(filepath.Join("..", "..", "config", "cobaltdb.conf")); err != nil {
		t.Fatalf("shipped config/cobaltdb.conf does not load: %v", err)
	}
}

func TestConfigEngineOptionsAreApplied(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "storage.key")
	if err := os.WriteFile(keyPath, []byte(strings.Repeat("ab", 32)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cv, err := loadConfigFile(writeConfig(t, "[storage]\nsync_mode = full\ncheckpoint_interval = 30s\nencryption_key_file = "+keyPath+
		"\n[security]\nrls_enabled = true\naudit_enabled = true\naudit_log_file = "+filepath.Join(dir, "audit.log")+
		"\n[monitoring]\nslow_query_enabled = true\nslow_query_threshold = 250ms\n"))
	if err != nil {
		t.Fatalf("loadConfigFile: %v", err)
	}
	opts := &engine.Options{}
	if err := applyConfigEngineOptions(cv, opts); err != nil {
		t.Fatalf("applyConfigEngineOptions: %v", err)
	}
	if opts.Maintenance.CheckpointInterval != 30*time.Second {
		t.Errorf("checkpoint interval = %v, want 30s", opts.Maintenance.CheckpointInterval)
	}
	if opts.CoreStorage.SyncMode != engine.SyncFull {
		t.Errorf("sync mode = %v, want SyncFull", opts.CoreStorage.SyncMode)
	}
	if want, _ := hex.DecodeString(strings.Repeat("ab", 32)); string(opts.Security.EncryptionKey) != string(want) {
		t.Errorf("encryption key not loaded from hex key file")
	}
	if !opts.Security.EnableRLS {
		t.Error("rls_enabled not applied")
	}
	if ac := opts.Security.AuditConfig; ac == nil || !ac.Enabled || ac.LogFile == "" {
		t.Errorf("audit config not applied: %+v", ac)
	}
	if !opts.SlowQueryLog.EnableSlowQueryLog || opts.SlowQueryLog.Threshold.String() != "250ms" {
		t.Errorf("slow query log not applied: %+v", opts.SlowQueryLog)
	}

	// audit_enabled without a log file is a configuration error.
	cv, err = loadConfigFile(writeConfig(t, "[security]\naudit_enabled = true\n"))
	if err != nil {
		t.Fatalf("loadConfigFile: %v", err)
	}
	if err := applyConfigEngineOptions(cv, &engine.Options{}); err == nil {
		t.Fatal("audit_enabled without audit_log_file was accepted")
	}
}

func TestConfigLocalInfileAndIndexAdvisor(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "cobaltdb.conf")
	body := "[server]\nindex_advisor = false\n[storage]\nwal_archive_dir = \"/var/lib/cobaltdb/wal_archive\"\n[mysql]\nlocal_infile = false\nmax_local_infile_bytes = 1048576\n[monitoring]\nhealth_tls = true\n[replication]\nbinlog_dir = \"/var/lib/cobaltdb/binlog\"\nserver_id = 42\n"
	if err := os.WriteFile(cfgPath, []byte(body), 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cv, err := loadConfigFile(cfgPath)
	if err != nil {
		t.Fatalf("loadConfigFile: %v", err)
	}
	if cv.IndexAdvisor == nil || *cv.IndexAdvisor {
		t.Fatalf("IndexAdvisor = %v, want false", cv.IndexAdvisor)
	}
	if cv.LocalInfile == nil || *cv.LocalInfile {
		t.Fatalf("LocalInfile = %v, want false", cv.LocalInfile)
	}
	if cv.MaxLocalInfileBytes != 1048576 {
		t.Fatalf("MaxLocalInfileBytes = %d, want 1048576", cv.MaxLocalInfileBytes)
	}

	localInfile := true
	maxBytes := int64(0)
	indexAdvisor := true
	healthTLS := false
	binlogDir := ""
	serverID := uint(1)
	walArchiveDir := ""
	applyConfigDefaults(cv, map[string]bool{}, serverFlagValues{
		localInfile:         &localInfile,
		maxLocalInfileBytes: &maxBytes,
		indexAdvisor:        &indexAdvisor,
		healthTLS:           &healthTLS,
		binlogDir:           &binlogDir,
		serverID:            &serverID,
		walArchiveDir:       &walArchiveDir,
	})
	if localInfile || maxBytes != 1048576 || indexAdvisor || !healthTLS || binlogDir != "/var/lib/cobaltdb/binlog" || serverID != 42 || walArchiveDir != "/var/lib/cobaltdb/wal_archive" {
		t.Fatalf("applyConfigDefaults did not apply values: localInfile=%v maxBytes=%d indexAdvisor=%v healthTLS=%v binlogDir=%q serverID=%d walArchiveDir=%q",
			localInfile, maxBytes, indexAdvisor, healthTLS, binlogDir, serverID, walArchiveDir)
	}
}

func TestApplyHardeningEnv(t *testing.T) {
	t.Setenv("COBALTDB_LOCAL_INFILE", "false")
	t.Setenv("COBALTDB_MAX_LOCAL_INFILE_BYTES", "2097152")
	t.Setenv("COBALTDB_INDEX_ADVISOR", "false")
	t.Setenv("COBALTDB_HEALTH_TLS", "true")

	localInfile := true
	maxBytes := int64(0)
	indexAdvisor := true
	healthTLS := false

	if err := applyHardeningEnv(&localInfile, &maxBytes, &indexAdvisor, &healthTLS); err != nil {
		t.Fatalf("applyHardeningEnv: %v", err)
	}
	if localInfile || maxBytes != 2097152 || indexAdvisor || !healthTLS {
		t.Fatalf("unexpected env values: localInfile=%v maxBytes=%d indexAdvisor=%v healthTLS=%v",
			localInfile, maxBytes, indexAdvisor, healthTLS)
	}

	t.Setenv("COBALTDB_MAX_LOCAL_INFILE_BYTES", "-5")
	if err := applyHardeningEnv(&localInfile, &maxBytes, &indexAdvisor, &healthTLS); err == nil {
		t.Fatal("expected negative COBALTDB_MAX_LOCAL_INFILE_BYTES to fail")
	}
}
