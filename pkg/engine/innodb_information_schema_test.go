package engine

import "testing"

// TestInnoDBInformationSchemaTables: INNODB_FOREIGN/_COLS list foreign
// keys with InnoDB's action bits, INNODB_TABLES counts the hidden
// columns, and InnoDB's other tables answer with MySQL's shapes.
func TestInnoDBInformationSchemaTables(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE p (a INT PRIMARY KEY, b INT, UNIQUE KEY (b, a))",
		"CREATE TABLE c1 (x INT, y INT, z INT, FOREIGN KEY (x) REFERENCES p(a), "+
			"CONSTRAINT named FOREIGN KEY (y, z) REFERENCES p(b, a) ON DELETE CASCADE ON UPDATE SET NULL, "+
			"FOREIGN KEY (z) REFERENCES p(a) ON DELETE NO ACTION ON UPDATE RESTRICT, "+
			"FOREIGN KEY (y) REFERENCES p(a) ON DELETE SET NULL ON UPDATE CASCADE)",
		"CREATE TABLE ai (id INT AUTO_INCREMENT PRIMARY KEY, v INT, KEY (v))",
		"INSERT INTO ai (v) VALUES (1), (2), (3)")
	for _, c := range []struct{ q, want string }{
		{"SELECT * FROM information_schema.INNODB_FOREIGN",
			"cobaltdb/c1_ibfk_1,cobaltdb/c1,cobaltdb/p,1,48 cobaltdb/c1_ibfk_2,cobaltdb/c1,cobaltdb/p,1,16 " +
				"cobaltdb/c1_ibfk_3,cobaltdb/c1,cobaltdb/p,1,6 cobaltdb/named,cobaltdb/c1,cobaltdb/p,2,9"},
		{"SELECT * FROM information_schema.INNODB_FOREIGN_COLS WHERE ID = 'cobaltdb/named'",
			"cobaltdb/named,y,b,1 cobaltdb/named,z,a,2"},
		{"SELECT NAME, N_COLS FROM information_schema.INNODB_TABLES ORDER BY NAME",
			"cobaltdb/ai,5 cobaltdb/c1,6 cobaltdb/p,5"},
		{"SELECT NAME, NUM_ROWS, AUTOINC FROM information_schema.INNODB_TABLESTATS WHERE NAME = 'cobaltdb/ai'",
			"cobaltdb/ai,3,4"},
		{"SELECT COUNT(*), SUM(STATUS = 'enabled') FROM information_schema.INNODB_METRICS", "314,74"},
		{"SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'innodb_page_size'", "16384"},
		{"SELECT RESOURCE_GROUP_NAME FROM information_schema.RESOURCE_GROUPS", "USR_default SYS_default"},
		{"SELECT GROUP_CONCAT(page_size) FROM information_schema.INNODB_CMP", "1024,2048,4096,8192,16384"},
		{"SELECT COUNT(*) FROM information_schema.INNODB_BUFFER_PAGE", "0"},
		// The statements above, counted by digest (statement_digests.go).
		{"SELECT SIGN(COUNT(*)) FROM performance_schema.events_statements_summary_by_digest e WHERE e.COUNT_STAR > 0", "1"},
		{"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema'", "78"},
		{"SELECT COUNT(*), SUM(LENGTH(DEFINITION)) FROM information_schema.ST_SPATIAL_REFERENCE_SYSTEMS WHERE ORGANIZATION = 'EPSG'", "5237,4469053"},
		{"SELECT SRS_NAME, ORGANIZATION_COORDSYS_ID FROM information_schema.ST_SPATIAL_REFERENCE_SYSTEMS WHERE SRS_ID = 3857", "WGS 84 / Pseudo-Mercator,3857"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
