package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestFullTextMatchFollowsInnoDB pins MySQL 8.4's rows for MATCH ...
// AGAINST. Every search word had to occur as a substring (AND, 'fox' found
// 'foxes', 'user' found 'user_name') and BOOLEAN MODE operators were read
// as words, so '+fox -quick' returned rows holding quick. Natural language
// mode matches any whole word; short words and stopwords are not indexed.
func TestFullTextMatchFollowsInnoDB(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, t TEXT, FULLTEXT KEY f (t))")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1,'The quick brown fox'),(2,'foxes are quick'),(3,'çağrı merkezi'),"+
		"(4,'database internals, B-trees'),(5,'an it is'),(6,'Go go-lang tips'),(7,'user_name field'),(8,'hello world from test')")
	cases := []struct{ against, want string }{
		{"'fox database'", "1;4"},
		{"'Go'", ""},
		{"'trees'", "4"},
		{"'user'", ""},
		{"'user_name'", "7"},
		{"'fox*' IN BOOLEAN MODE", "1;2"},
		{`'"quick brown"' IN BOOLEAN MODE`, "1"},
		{"'+quick -brown' IN BOOLEAN MODE", "2"},
		{"'quick fox' IN BOOLEAN MODE", "1;2"},
		{"'-quick' IN BOOLEAN MODE", ""},
		{"'+the +fox' IN BOOLEAN MODE", ""},
		{"'+(fox database) +quick' IN BOOLEAN MODE", "1"},
		{"'>hello <world' IN BOOLEAN MODE", "8"},
		{"'dat*' IN BOOLEAN MODE", "4"},
		{"'+go' IN BOOLEAN MODE", ""},
		{"'database' WITH QUERY EXPANSION", "4"},
		{"'database' IN NATURAL LANGUAGE MODE", "4"},
	}
	for _, c := range cases {
		q := "SELECT id FROM d WHERE MATCH(t) AGAINST(" + c.against + ") ORDER BY id"
		if got := rowsToStr(t, db, ctx, q); got != c.want {
			t.Errorf("%s = %q, want %q", q, got, c.want)
		}
	}
}
