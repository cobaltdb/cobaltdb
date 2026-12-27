package engine

import "testing"

// The *_EXTENSIONS tables list every table, column, index and database
// with NULL engine attributes, VIEW_ROUTINE_USAGE the stored functions a
// view calls, INNODB_FT_DEFAULT_STOPWORD InnoDB's stopwords; role,
// profiling and optimizer trace tables exist and are empty. Rows are
// MySQL 8.4's for the same schema.
func TestInformationSchemaExtensionTables(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE xp (id INT PRIMARY KEY, u INT UNIQUE, c INT, KEY kc (c), CHECK (c > 0))",
		"CREATE TABLE xch (id INT PRIMARY KEY, pid INT, CONSTRAINT fk FOREIGN KEY (pid) REFERENCES xp(id))",
		"CREATE VIEW xv AS SELECT id FROM xp",
		"CREATE FUNCTION xf() RETURNS INT DETERMINISTIC RETURN 1",
		"CREATE VIEW xvf AS SELECT xf() AS x, id FROM xp")
	check := func(q, want string) {
		t.Helper()
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
	check("SELECT TABLE_NAME, ENGINE_ATTRIBUTE IS NULL FROM information_schema.TABLES_EXTENSIONS WHERE TABLE_NAME LIKE 'x%'",
		"xch,true xp,true xv,true xvf,true")
	check("SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS_EXTENSIONS WHERE TABLE_NAME LIKE 'x%'",
		"xch,id xch,pid xp,c xp,id xp,u xv,id xvf,id xvf,x")
	check("SELECT CONSTRAINT_NAME, TABLE_NAME FROM information_schema.TABLE_CONSTRAINTS_EXTENSIONS WHERE TABLE_NAME LIKE 'x%'",
		"fk,xch PRIMARY,xch kc,xp PRIMARY,xp u,xp")
	check("SELECT COUNT(*), MIN(OPTIONS) FROM information_schema.SCHEMATA_EXTENSIONS WHERE SCHEMA_NAME = DATABASE()", "1,")
	check("SELECT TABLE_NAME, SPECIFIC_NAME FROM information_schema.VIEW_ROUTINE_USAGE", "xvf,xf")
	check("SELECT COUNT(*), GROUP_CONCAT(value) FROM information_schema.INNODB_FT_DEFAULT_STOPWORD",
		"36,a,about,an,are,as,at,be,by,com,de,en,for,from,how,i,in,is,it,la,of,on,or,that,the,this,to,was,what,when,where,who,will,with,und,the,www")
	for _, table := range []string{"PROFILING", "OPTIMIZER_TRACE", "ENABLED_ROLES", "APPLICABLE_ROLES",
		"ADMINISTRABLE_ROLE_AUTHORIZATIONS", "ROLE_TABLE_GRANTS", "ROLE_COLUMN_GRANTS", "ROLE_ROUTINE_GRANTS", "USER_ATTRIBUTES"} {
		check("SELECT COUNT(*) FROM information_schema."+table, "0")
	}
	check("SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'TABLES_EXTENSIONS'", "SYSTEM VIEW")
}
