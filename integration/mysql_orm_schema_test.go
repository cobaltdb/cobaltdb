package integration

import (
	"strings"
	"testing"
)

// TestORMSchemaStatements: schema statements Laravel, Django and Rails
// migrations emit failed: column types such as LONGTEXT, MEDIUMINT,
// DOUBLE PRECISION, TIME, VARBINARY or SERIAL were parse errors, and so
// were CREATE TABLE ... LIKE and SHOW PROCESSLIST.
func TestORMSchemaStatements(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		// Laravel
		"create table `sessions` (`id` varchar(255) not null, `user_id` bigint unsigned null, `ip_address` varchar(45) null, " +
			"`payload` longtext not null, `last_activity` int not null, primary key (`id`)) " +
			"default character set utf8mb4 collate 'utf8mb4_unicode_ci'",
		"alter table `sessions` add index `sessions_user_id_index`(`user_id`)",
		// Django
		"CREATE TABLE `django_migrations` (`id` bigint AUTO_INCREMENT NOT NULL PRIMARY KEY, `app` varchar(255) NOT NULL, " +
			"`name` varchar(255) NOT NULL, `applied` datetime(6) NOT NULL)",
		// Rails
		"CREATE TABLE `ar_internal_metadata` (`key` varchar(255) NOT NULL PRIMARY KEY, `value` varchar(255), " +
			"`created_at` datetime(6) NOT NULL, `updated_at` datetime(6) NOT NULL)",
		"CREATE TABLE types (a TINYINT(1), c MEDIUMINT, d DOUBLE PRECISION, g BIT(1), h YEAR, j BINARY(16), " +
			"k VARBINARY(255), l TINYTEXT, m MEDIUMTEXT, n LONGBLOB, q TIME(3), r DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6), " +
			"t SERIAL, w CHARACTER VARYING(20), year INT, time TEXT)",
		"INSERT INTO types (c, h, q, w, year, time) VALUES (5, 2024, '10:20:30', 'x', 1, 't')",
		"CREATE TABLE sessions_copy LIKE sessions",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"types", `SELECT c, h, q, r IS NOT NULL, t, w, year, time FROM types`, "5|2024|10:20:30|true|1|x|1|t"},
		{"like copies keys", `SELECT index_name FROM information_schema.statistics WHERE table_name = 'sessions_copy' ORDER BY 1`,
			"PRIMARY;sessions_copy_sessions_user_id_index"},
		{"like copies no rows", `SELECT COUNT(*) FROM sessions_copy`, "0"},
	})
	if got := rowsToStr(t, db, ctx, "SHOW PROCESSLIST"); strings.HasPrefix(got, "ERR:") {
		t.Errorf("SHOW PROCESSLIST: %s", got)
	}
}
