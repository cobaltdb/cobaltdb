package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Statements that migration tools, ORMs and mysqldump send and that failed
// to parse or were unknown: CREATE DATABASE, START TRANSACTION WITH
// CONSISTENT SNAPSHOT (mysqldump --single-transaction), COMMIT WORK and
// AND NO CHAIN, INSERT ... AS alias ON DUPLICATE KEY UPDATE (MySQL 8.0.19
// upserts), INSERT () VALUES (), DROP TEMPORARY TABLE, ALTER TABLE ...
// AUTO_INCREMENT = n, TIMESTAMPDIFF/TIMESTAMPADD with a bare unit and the
// UTC_* functions.
func TestMySQLToolStatements(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, s := range []string{
		"CREATE DATABASE IF NOT EXISTS app",
		"CREATE DATABASE app2 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
		"CREATE SCHEMA app3",
		"CREATE TABLE users (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(100) UNIQUE, name VARCHAR(50) DEFAULT 'x')",
		"INSERT INTO users (email, name) VALUES ('a@x.io', 'A')",
		"INSERT INTO users (email, name) VALUES ('a@x.io', 'A2'), ('b@x.io', 'B') AS new ON DUPLICATE KEY UPDATE name = CONCAT(new.name, '!')",
		"INSERT INTO users () VALUES ()",
		"INSERT INTO users VALUES ()",
		"START TRANSACTION WITH CONSISTENT SNAPSHOT",
		"COMMIT",
		"START TRANSACTION READ WRITE, WITH CONSISTENT SNAPSHOT",
		"COMMIT WORK",
		"BEGIN WORK",
		"ROLLBACK WORK",
		"BEGIN",
		"COMMIT AND NO CHAIN NO RELEASE",
		"CREATE TEMPORARY TABLE tmp_ids (id INT)",
		"DROP TEMPORARY TABLE tmp_ids",
		"DROP TEMPORARY TABLE IF EXISTS tmp_ids",
		"ALTER TABLE users AUTO_INCREMENT = 100",
		"INSERT INTO users (email) VALUES ('c@x.io')",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}

	for q, want := range map[string]string{
		"SELECT GROUP_CONCAT(name ORDER BY id SEPARATOR '|') FROM users WHERE email IS NOT NULL": "A2!|B|x",
		"SELECT COUNT(*) FROM users WHERE email IS NULL AND name = 'x'":                          "2",
		"SELECT MAX(id) FROM users":                                                "100",
		"SELECT TIMESTAMPDIFF(DAY, '2024-01-01', '2024-03-01')":                    "60",
		"SELECT TIMESTAMPDIFF(MONTH, '2024-01-31', '2024-02-29')":                  "0",
		"SELECT TIMESTAMPDIFF(MONTH, '2024-01-15', '2024-03-15 00:00:00')":         "2",
		"SELECT TIMESTAMPDIFF(MONTH, '2024-03-15', '2024-01-16')":                  "-1",
		"SELECT TIMESTAMPDIFF(SQL_TSI_YEAR, '2020-02-29', '2024-02-28')":           "3",
		"SELECT TIMESTAMPDIFF(HOUR, '2024-01-01 10:00:00', '2024-01-01 07:30:00')": "-2",
		"SELECT TIMESTAMPDIFF(QUARTER, '2024-01-01', '2024-12-31')":                "3",
		"SELECT TIMESTAMPADD(MONTH, 1, '2024-01-31')":                              "2024-02-29",
		"SELECT TIMESTAMPADD(MINUTE, 90, '2024-01-31 23:00:00')":                   "2024-02-01 00:30:00",
		"SELECT LENGTH(UTC_TIMESTAMP()) + LENGTH(UTC_DATE) + LENGTH(UTC_TIME())":   "37",
	} {
		var got string
		if err := db.QueryRowContext(ctx, q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}

	// AND CHAIN starts a new transaction, as in MySQL; AND CHAIN RELEASE
	// is a syntax error.
	if _, err := db.ExecContext(ctx, "COMMIT AND CHAIN"); err != nil {
		t.Errorf("COMMIT AND CHAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Errorf("ROLLBACK: %v", err)
	}
	if _, err := db.ExecContext(ctx, "COMMIT AND CHAIN RELEASE"); err == nil {
		t.Error("COMMIT AND CHAIN RELEASE was accepted")
	}
}
