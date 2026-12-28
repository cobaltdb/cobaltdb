package engine

import (
	"strings"
	"testing"
)

// 1093 names the changed table by its alias when it has one, as MySQL
// writes the target.
func TestTargetTableErrorNamesAlias(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE mq (id INT, v INT)")
	for q, want := range map[string]string{
		"UPDATE mq AS x SET v = 1 WHERE id IN (SELECT id FROM mq)": "'x'",
		"DELETE FROM mq AS y WHERE id IN (SELECT id FROM mq)":      "'y'",
		"DELETE z FROM mq z WHERE id IN (SELECT id FROM mq)":       "'z'",
		"UPDATE mq SET v = 1 WHERE id IN (SELECT id FROM mq AS q)": "'mq'",
		"DELETE mq FROM mq WHERE id IN (SELECT id FROM mq)":        "'mq'",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "target table "+want) {
			t.Errorf("%s: %v, want target table %s", q, err, want)
		}
	}
}
