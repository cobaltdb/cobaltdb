package integration

import "testing"

// Schema introspection by Doctrine DBAL and Hibernate (Connector/J
// metadata). Doctrine selects t.AUTO_INCREMENT (a keyword after a
// qualifier's dot did not parse) and joins TABLES with
// COLLATION_CHARACTER_SET_APPLICABILITY (missing), so it saw no tables;
// Hibernate reads INFORMATION_SCHEMA.KEYWORDS (missing) to find its
// dialect. COLLATIONS listed utf8mb4_bin twice and none of the other
// collations tables declare.
func TestDoctrineAndHibernateIntrospection(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(10) COLLATE utf8mb4_unicode_520_ci) COLLATE utf8mb4_0900_ai_ci")
	mustExec(t, db, ctx, "CREATE TABLE u (id INT PRIMARY KEY, `key` INT)")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (1, 5)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"doctrine tables", "SELECT t.TABLE_NAME, t.AUTO_INCREMENT, ccsa.CHARACTER_SET_NAME FROM information_schema.TABLES t INNER JOIN information_schema.COLLATION_CHARACTER_SET_APPLICABILITY ccsa ON ccsa.COLLATION_NAME = t.TABLE_COLLATION WHERE t.TABLE_TYPE = 'BASE TABLE' ORDER BY 1", "t|1|utf8mb4;u|NULL|utf8mb4"},
		{"keyword column after dot", "SELECT u.key, u.id FROM u", "5|1"},
		{"keywords", "SELECT COUNT(*) FROM information_schema.KEYWORDS WHERE WORD IN ('SELECT', 'KEY') AND RESERVED = 1", "2"},
		{"collations once", "SELECT COUNT(*), COUNT(DISTINCT COLLATION_NAME) FROM information_schema.COLLATIONS", "286|286"},
		{"declared collation listed", "SELECT ID FROM information_schema.COLLATIONS WHERE COLLATION_NAME = 'utf8mb4_unicode_520_ci'", "246"},
		{"default", "SELECT COLLATION_NAME FROM information_schema.COLLATIONS WHERE IS_DEFAULT = 'Yes' AND CHARACTER_SET_NAME = 'utf8mb4'", "utf8mb4_0900_ai_ci"},
	})
}
