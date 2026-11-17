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

// TestFullTextRelevance pins MySQL 8.4's MATCH values: InnoDB's
// relevance (term count times IDF squared, IDF = log10(rows / rows with
// the term), in single precision), so ORDER BY MATCH(...) DESC ranks rows;
// MATCH was true/false. A term in every row still matches, with a tiny
// relevance.
func TestFullTextRelevance(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, t TEXT, u TEXT, FULLTEXT KEY f (t, u))")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1,'quick fox quick','x'),(2,'lazy dog','fox'),(3,'quick brown dog','dog'),(4,'nothing here','nada'),(5,'programming','go'),(6,'more programming','x')")
	for q, want := range map[string]string{
		"SELECT id, MATCH(t,u) AGAINST('quick'), MATCH(t,u) AGAINST('quick dog') FROM d WHERE id <= 3 ORDER BY id": "1|0.45528939366340637|0.45528939366340637;2|0|0.22764469683170319;3|0.22764469683170319|0.6829341053962708",
		"SELECT id FROM d WHERE MATCH(t,u) AGAINST('quick dog') ORDER BY MATCH(t,u) AGAINST('quick dog') DESC, id": "3;1;2",
		"SELECT id, MATCH(t,u) AGAINST('+quick -brown' IN BOOLEAN MODE) FROM d WHERE id IN (1, 3) ORDER BY id":     "1|0.45528939366340637;3|0",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE e (id INT PRIMARY KEY, t TEXT, FULLTEXT KEY f (t))")
	mustExec(t, db, ctx, "INSERT INTO e VALUES (1,'programming go'),(2,'programming python')")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*), MAX(MATCH(t) AGAINST('programming')) > 0 FROM e WHERE MATCH(t) AGAINST('programming')"); got != "2|true" {
		t.Errorf("term in every row: %s", got)
	}
}
