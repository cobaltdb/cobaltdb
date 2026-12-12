package catalog

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestRLS_ConcurrentSelectWithContextIsolation(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(64, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)
	cat.EnableRLS()

	createStmt, _ := query.Parse("CREATE TABLE secrets (id INTEGER PRIMARY KEY, owner TEXT, val TEXT)")
	if err := cat.CreateTable(createStmt.(*query.CreateTableStmt)); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	cat.rlsManager.EnableTable("secrets")
	if err := cat.rlsManager.CreatePolicy(&security.Policy{
		Name:       "owner_only",
		TableName:  "secrets",
		Type:       security.PolicySelect,
		Expression: "owner = CURRENT_USER()",
		Enabled:    true,
	}); err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}

	bypassCtx := context.WithValue(context.Background(), security.RLSBypassKey, true)
	for _, sql := range []string{
		"INSERT INTO secrets VALUES (1, 'alice', 'alice_secret_1')",
		"INSERT INTO secrets VALUES (2, 'alice', 'alice_secret_2')",
		"INSERT INTO secrets VALUES (3, 'bob', 'bob_secret_1')",
		"INSERT INTO secrets VALUES (4, 'bob', 'bob_secret_2')",
	} {
		ins, _ := query.Parse(sql)
		if _, _, err := cat.Insert(bypassCtx, ins.(*query.InsertStmt), nil); err != nil {
			t.Fatalf("Insert %s: %v", sql, err)
		}
	}

	selParsed, _ := query.Parse("SELECT owner, val FROM secrets")
	selStmt := selParsed.(*query.SelectStmt)

	aliceCtx := context.WithValue(context.Background(), security.RLSUserKey, "alice")
	bobCtx := context.WithValue(context.Background(), security.RLSUserKey, "bob")

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			user := "alice"
			ctx := aliceCtx
			if id%2 == 1 {
				user = "bob"
				ctx = bobCtx
			}
			for i := 0; i < 100; i++ {
				_, rows, err := cat.SelectWithContext(ctx, selStmt, nil)
				if err != nil {
					t.Errorf("SelectWithContext(%s): %v", user, err)
					return
				}
				if len(rows) != 2 {
					t.Errorf("user %s got %d rows, want 2: %v", user, len(rows), rows)
					return
				}
				for _, r := range rows {
					if fmt.Sprint(r[0]) != user {
						t.Errorf("CROSS-USER RLS LEAK: user %s saw row owned by %T(%v)", user, r[0], r[0])
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
}
