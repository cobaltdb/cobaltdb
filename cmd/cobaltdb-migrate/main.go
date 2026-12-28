// cobaltdb-migrate is a database migration tool for CobaltDB
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/cobaltdb/cobaltdb/sdk/go"
	_ "github.com/go-sql-driver/mysql"
)

// version is injected at build time via -ldflags="-X main.version=...".
var version = "dev"

// buildVersion is the version the binary was built with (main's flag
// variable of the same name hides the package variable there).
func buildVersion() string { return version }

// Migration represents a single migration
type Migration struct {
	Version   int64
	Name      string
	UpSQL     string
	DownSQL   string
	Timestamp time.Time
}

// MigrationRecord tracks applied migrations
type MigrationRecord struct {
	Version   int64     `db:"version"`
	Name      string    `db:"name"`
	AppliedAt time.Time `db:"applied_at"`
}

func main() {
	var (
		driver  = flag.String("driver", "mysql", `Driver: "mysql" (a running server over the MySQL protocol) or "cobaltdb" (an embedded database file)`)
		dsn     = flag.String("dsn", "", `Connection string (required). mysql: "user:pass@tcp(host:3307)/db"; cobaltdb: "database=/path/to/db"`)
		dir     = flag.String("dir", "./migrations", "Migrations directory")
		command = flag.String("cmd", "up", "Command: up, down, status, create, version")
		version = flag.Int64("version", 0, "Target version for up/down")
		name    = flag.String("name", "", "Migration name for create command")
	)
	flag.Parse()

	if *command == "version" {
		fmt.Println("cobaltdb-migrate", buildVersion())
		return
	}

	// Scaffolding new migration files does not require a database connection.
	if *command == "create" {
		if *name == "" {
			fmt.Fprintf(os.Stderr, "Migration name required\n")
			os.Exit(1)
		}
		if err := createMigration(*dir, *name); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// The old default ("host=localhost port=4200" with the embedded driver)
	// never reached a server: the SDK driver ignores host/port and silently
	// created ./cobaltdb in the working directory.
	if err := validateConnectionFlags(*driver, *dsn); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(2)
	}
	db, err := sql.Open(*driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to connect: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	// Ensure migrations table exists
	if err := ensureMigrationsTable(db); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create migrations table: %v\n", err)
		closeSQLDBAndExit(db, 1)
	}

	switch *command {
	case "up":
		err = migrateUp(db, *dir, *version)
	case "down":
		versionSet := false
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "version" {
				versionSet = true
			}
		})
		if !versionSet {
			err = fmt.Errorf("target version required for down migration (use -version 0 to revert all)")
		} else {
			err = migrateDown(db, *dir, *version)
		}
	case "status":
		err = showStatus(db, *dir)
	case "create":
		if *name == "" {
			fmt.Fprintf(os.Stderr, "Migration name required\n")
			closeSQLDBAndExit(db, 1)
		}
		err = createMigration(*dir, *name)
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", *command)
		closeSQLDBAndExit(db, 1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		closeSQLDBAndExit(db, 1)
	}
}

func closeSQLDBAndExit(db *sql.DB, code int) {
	if db != nil {
		if err := db.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to close database: %v\n", err)
		}
	}
	os.Exit(code)
}

// validateConnectionFlags rejects connection settings that cannot do what
// they appear to: an empty DSN, an unknown driver, or host/port settings
// handed to the embedded driver (which opens a local file instead).
func validateConnectionFlags(driver, dsn string) error {
	if strings.TrimSpace(dsn) == "" {
		return fmt.Errorf("-dsn is required (mysql: \"user:pass@tcp(host:3307)/db\", cobaltdb: \"database=/path/to/db\")")
	}
	switch driver {
	case "mysql":
		return nil
	case "cobaltdb":
		lower := strings.ToLower(dsn)
		if strings.Contains(lower, "host=") || strings.Contains(lower, "port=") || strings.HasPrefix(lower, "cobaltdb://") {
			return fmt.Errorf("the cobaltdb driver opens an embedded database file and ignores host/port; use -driver mysql to reach a server")
		}
		return nil
	}
	return fmt.Errorf("unknown -driver %q (want mysql or cobaltdb)", driver)
}

// splitSQLStatements splits a migration script into statements on top-level
// semicolons, ignoring semicolons inside quoted strings, quoted identifiers
// and comments. Statements are executed one at a time: the engine (and the
// MySQL protocol without multi-statements) rejects several statements in one
// Exec, so multi-statement migration files used to fail with a parse error.
func splitSQLStatements(script string) []string {
	var (
		stmts []string
		cur   strings.Builder
	)
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" && !onlyComments(s) {
			stmts = append(stmts, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			j := i + 1
			for j < len(script) {
				if script[j] == c {
					if j+1 < len(script) && script[j+1] == c {
						j += 2 // doubled quote escapes itself
						continue
					}
					break
				}
				if script[j] == '\\' && c != '`' && j+1 < len(script) {
					j += 2
					continue
				}
				j++
			}
			end := j + 1
			if end > len(script) {
				end = len(script)
			}
			cur.WriteString(script[i:end])
			i = end - 1
		case c == '-' && i+1 < len(script) && script[i+1] == '-':
			j := strings.IndexByte(script[i:], '\n')
			if j < 0 {
				j = len(script) - i
			}
			cur.WriteString(script[i : i+j])
			i += j - 1
		case c == '#':
			j := strings.IndexByte(script[i:], '\n')
			if j < 0 {
				j = len(script) - i
			}
			cur.WriteString(script[i : i+j])
			i += j - 1
		case c == '/' && i+1 < len(script) && script[i+1] == '*':
			j := strings.Index(script[i+2:], "*/")
			end := len(script)
			if j >= 0 {
				end = i + 2 + j + 2
			}
			cur.WriteString(script[i:end])
			i = end - 1
		case c == ';':
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return stmts
}

// onlyComments reports whether s consists solely of SQL comments.
func onlyComments(s string) bool {
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "--") && !strings.HasPrefix(line, "#") {
			if strings.HasPrefix(line, "/*") && strings.HasSuffix(line, "*/") {
				continue
			}
			return false
		}
	}
	return true
}

// execScript runs every statement of a migration script inside tx.
func execScript(tx *sql.Tx, script string) error {
	for _, stmt := range splitSQLStatements(script) {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("%w\n  in statement: %s", err, stmt)
		}
	}
	return nil
}

func ensureMigrationsTable(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`)
	return err
}

func migrateUp(db *sql.DB, dir string, targetVersion int64) error {
	migrations, err := loadMigrations(dir)
	if err != nil {
		return fmt.Errorf("failed to load migrations: %w", err)
	}

	if len(migrations) == 0 {
		fmt.Println("No migrations found")
		return nil
	}

	applied, err := getAppliedMigrations(db)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}

	for _, m := range migrations {
		// Skip if already applied
		if _, ok := applied[m.Version]; ok {
			continue
		}

		// Stop if target version reached
		if targetVersion > 0 && m.Version > targetVersion {
			break
		}

		// Apply migration
		fmt.Printf("Applying migration %d: %s\n", m.Version, m.Name)

		if err := applyMigration(db, m); err != nil {
			return fmt.Errorf("failed to apply migration %d: %w", m.Version, err)
		}

		fmt.Printf("✓ Applied migration %d\n", m.Version)
	}

	fmt.Println("\nMigrations complete!")
	return nil
}

func migrateDown(db *sql.DB, dir string, targetVersion int64) error {
	migrations, err := loadMigrations(dir)
	if err != nil {
		return fmt.Errorf("failed to load migrations: %w", err)
	}

	applied, err := getAppliedMigrations(db)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}

	if targetVersion < 0 {
		return fmt.Errorf("target version must be >= 0 for down migration")
	}

	// Sort migrations in reverse order for down
	sort.Slice(migrations, func(i, j int) bool {
		return migrations[i].Version > migrations[j].Version
	})

	for _, m := range migrations {
		// Skip if not applied yet
		if _, ok := applied[m.Version]; !ok {
			continue
		}

		// Stop if target version reached
		if m.Version <= targetVersion {
			break
		}

		// Apply down migration
		fmt.Printf("Reverting migration %d: %s\n", m.Version, m.Name)

		if err := revertMigration(db, m); err != nil {
			return fmt.Errorf("failed to revert migration %d: %w", m.Version, err)
		}

		fmt.Printf("✓ Reverted migration %d\n", m.Version)
	}

	fmt.Println("\nRollback complete!")
	return nil
}

func showStatus(db *sql.DB, dir string) error {
	migrations, err := loadMigrations(dir)
	if err != nil {
		return fmt.Errorf("failed to load migrations: %w", err)
	}

	applied, err := getAppliedMigrations(db)
	if err != nil {
		return fmt.Errorf("failed to get applied migrations: %w", err)
	}

	fmt.Println("\nMigration Status")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("%-10s %-30s %-20s\n", "Version", "Name", "Status")
	fmt.Println(strings.Repeat("-", 60))

	for _, m := range migrations {
		status := "Pending"
		if _, ok := applied[m.Version]; ok {
			status = "Applied"
		}
		fmt.Printf("%-10d %-30s %-20s\n", m.Version, m.Name, status)
	}

	fmt.Println()
	return nil
}

func createMigration(dir, name string) error {
	// Create migrations directory if needed
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("failed to create migrations directory: %w", err)
	}

	// Sanitize and validate name against path traversal.
	name = strings.TrimSpace(strings.ToLower(name))
	name = strings.ReplaceAll(name, " ", "_")
	if name == "" || strings.Contains(name, "/") || strings.Contains(name, "\\") || strings.Contains(name, "..") {
		return fmt.Errorf("invalid migration name %q: must not contain path separators or '..'", name)
	}

	// Create migration files using the same timestamp version in both filename
	// and header comments so they match what loadMigrations parses.
	timestamp := time.Now().Format("20060102150405")
	baseName := fmt.Sprintf("%s_%s", timestamp, name)

	upFile := filepath.Join(dir, fmt.Sprintf("%s_up.sql", baseName))
	downFile := filepath.Join(dir, fmt.Sprintf("%s_down.sql", baseName))

	// Create up file
	upContent := fmt.Sprintf("-- Migration: %s\n-- Version: %s\n\n", name, timestamp)
	if err := os.WriteFile(upFile, []byte(upContent), 0600); err != nil {
		return fmt.Errorf("failed to create up file: %w", err)
	}

	// Create down file
	downContent := fmt.Sprintf("-- Rollback: %s\n-- Version: %s\n\n", name, timestamp)
	if err := os.WriteFile(downFile, []byte(downContent), 0600); err != nil {
		return fmt.Errorf("failed to create down file: %w", err)
	}

	fmt.Printf("Created migration files:\n")
	fmt.Printf("  %s\n", upFile)
	fmt.Printf("  %s\n", downFile)

	return nil
}

func loadMigrations(dir string) ([]Migration, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var migrations []Migration
	versionFiles := make(map[int64]string)

	for _, file := range files {
		if file.IsDir() {
			continue
		}

		name := file.Name()
		if !strings.HasSuffix(name, "_up.sql") {
			continue
		}

		// Parse version from filename (timestamp format: YYYYMMDDHHMMSS)
		parts := strings.Split(name, "_")
		if len(parts) < 2 {
			continue
		}

		timestamp := parts[0]
		version, err := strconv.ParseInt(timestamp, 10, 64)
		if err != nil {
			continue
		}
		if previous, ok := versionFiles[version]; ok {
			return nil, fmt.Errorf("duplicate migration version %d: %s and %s", version, previous, name)
		}
		versionFiles[version] = name

		// Load up SQL
		upPath, err := migrationFilePath(dir, name)
		if err != nil {
			return nil, err
		}
		upSQL, err := os.ReadFile(upPath) // #nosec G304 - migration file name comes from ReadDir and is validated to stay inside dir.
		if err != nil {
			return nil, fmt.Errorf("failed to read %s: %w", name, err)
		}

		// Load down SQL. A missing down file is deliberately lenient (empty
		// DownSQL: the revert removes the record only), but a real read
		// failure must fail the load — swallowing it let a rollback drop the
		// migration record without reverting the schema change.
		downName := strings.TrimSuffix(name, "_up.sql") + "_down.sql"
		downPath, err := migrationFilePath(dir, downName)
		if err != nil {
			return nil, err
		}
		downSQL, err := os.ReadFile(downPath) // #nosec G304 - migration file name is validated to stay inside dir.
		if err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("failed to read %s: %w", downName, err)
		}

		// Extract migration name from filename
		migName := strings.TrimSuffix(strings.TrimPrefix(name, timestamp+"_"), "_up.sql")
		migName = strings.ReplaceAll(migName, "_", " ")

		migrations = append(migrations, Migration{
			Version:   version,
			Name:      migName,
			UpSQL:     string(upSQL),
			DownSQL:   string(downSQL),
			Timestamp: parseTimestamp(timestamp),
		})
	}

	// Sort by version
	sort.Slice(migrations, func(i, j int) bool {
		return migrations[i].Version < migrations[j].Version
	})

	return migrations, nil
}

func migrationFilePath(dir, fileName string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("migration directory cannot be empty")
	}
	if fileName == "" || fileName == "." || fileName == ".." || filepath.IsAbs(fileName) || filepath.Base(fileName) != fileName {
		return "", fmt.Errorf("invalid migration file name: %q", fileName)
	}

	cleanDir := filepath.Clean(dir)
	path := filepath.Join(cleanDir, fileName)
	rel, err := filepath.Rel(cleanDir, path)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("migration file escapes directory: %s", fileName)
	}
	return path, nil
}

func applyMigration(db *sql.DB, m Migration) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// An up migration without statements is an unedited template or an
	// empty file; recording it as applied would hide the mistake.
	if len(splitSQLStatements(m.UpSQL)) == 0 {
		return fmt.Errorf("migration %d has no SQL statements", m.Version)
	}

	// Record the version first, in the same transaction: a concurrent
	// migrator applying the same version then fails on the primary key and
	// rolls back its whole migration instead of applying it twice.
	_, err = tx.Exec(
		"INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)",
		m.Version, m.Name, time.Now().Format("2006-01-02 15:04:05"),
	)
	if err != nil {
		return fmt.Errorf("record version (already applied by another migrator?): %w", err)
	}

	if err := execScript(tx, m.UpSQL); err != nil {
		return err
	}

	return tx.Commit()
}

func revertMigration(db *sql.DB, m Migration) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// Execute down SQL
	if err := execScript(tx, m.DownSQL); err != nil {
		return err
	}

	// Remove migration record
	_, err = tx.Exec("DELETE FROM schema_migrations WHERE version = ?", m.Version)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func getAppliedMigrations(db *sql.DB) (map[int64]MigrationRecord, error) {
	rows, err := db.Query("SELECT version, name, applied_at FROM schema_migrations")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	migrations := make(map[int64]MigrationRecord)
	for rows.Next() {
		var r MigrationRecord
		var appliedAt interface{}
		if err := rows.Scan(&r.Version, &r.Name, &appliedAt); err != nil {
			return nil, err
		}
		r.AppliedAt, err = parseMigrationTime(appliedAt)
		if err != nil {
			return nil, fmt.Errorf("migration %d applied_at: %w", r.Version, err)
		}
		migrations[r.Version] = r
	}

	return migrations, rows.Err()
}

func parseMigrationTime(value interface{}) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		return v, nil
	case []byte:
		return parseMigrationTime(string(v))
	case string:
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999"} {
			if parsed, err := time.Parse(layout, v); err == nil {
				return parsed, nil
			}
		}
		return time.Time{}, fmt.Errorf("invalid migration timestamp: %q", v)
	default:
		return time.Time{}, fmt.Errorf("unsupported migration timestamp type: %T", value)
	}
}

func getNextVersion(dir string) (int64, error) {
	migrations, err := loadMigrations(dir)
	if err != nil {
		return 1, err
	}

	if len(migrations) == 0 {
		return 1, nil
	}

	maxVersion := int64(0)
	for _, m := range migrations {
		if m.Version > maxVersion {
			maxVersion = m.Version
		}
	}

	return maxVersion + 1, nil
}

func parseTimestamp(ts string) time.Time {
	t, _ := time.Parse("20060102150405", ts)
	return t
}
