package query

import "testing"

// FOR UPDATE/SHARE OF names a table of the query block by its alias when
// it has one, once (MySQL 8.4's 3568 and 3569).
func TestLockingTargetErrors(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT a FROM t FOR UPDATE OF nope":                             "Unresolved table name `nope` in locking clause.",
		"SELECT a FROM t s FOR UPDATE OF t":                              "Unresolved table name `t` in locking clause.",
		"SELECT a FROM t FOR SHARE OF T":                                 "Unresolved table name `T` in locking clause.",
		"SELECT * FROM u WHERE a IN (SELECT a FROM t x FOR UPDATE OF t)": "Unresolved table name `t` in locking clause.",
		"SELECT a FROM t FOR UPDATE OF t, t":                             "Table `t` appears in multiple locking clauses.",
	} {
		_, err := Parse(sql)
		var se *SyntaxError
		if err == nil {
			t.Errorf("%s: parsed", sql)
		} else if asSyntax(err, &se); se == nil || se.Err.Error() != want {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	for _, sql := range []string{
		"SELECT a FROM t s FOR UPDATE OF s",
		"SELECT a FROM t FOR SHARE OF db.t NOWAIT",
		"SELECT * FROM t e JOIN t f USING (a) FOR UPDATE OF f, e SKIP LOCKED",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func asSyntax(err error, out **SyntaxError) {
	if se, ok := err.(*SyntaxError); ok {
		*out = se
	}
}
