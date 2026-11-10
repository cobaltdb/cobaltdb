package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Case-insensitive ties as MySQL resolves them: MIN/MAX of a _ci column
// return the first of the values that compare equal in key order (an
// unordered scan returned any), and ORDER BY 1 on LEFT(col, 2) of a _ci
// column sorts folded, like the same expression under an alias (it sorted
// byte-wise: 'AP' before 'Ap').
func TestCaseInsensitiveTies(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE f (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_general_ci, t VARCHAR(20) COLLATE utf8mb4_general_ci)")
	mustExec(t, db, ctx, "INSERT INTO f VALUES (1,'Apple','x'),(2,'apple','X'),(3,'APPLE pie','y'),(4,'Berry','Y'),(5,'berry','z'),(6,'cherry','Z')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT MIN(s), MAX(t), MIN(t), MAX(s) FROM f", "Apple|z|x|cherry"},
		{"SELECT LEFT(s, 2) FROM f ORDER BY 1", "Ap;ap;AP;Be;be;ch"},
		{"SELECT DISTINCT LEFT(s, 2) FROM f ORDER BY 1", "Ap;Be;ch"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
