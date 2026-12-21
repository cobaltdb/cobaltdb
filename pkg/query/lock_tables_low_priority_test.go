package query

import "testing"

func TestParseLockTablesRejectsLowPriorityWrite(t *testing.T) {
	if _, err := Parse("LOCK TABLES lock_probe LOW_PRIORITY WRITE"); err == nil {
		t.Fatal("LOCK TABLES ... LOW_PRIORITY WRITE should be rejected (removed in MySQL 8.4)")
	}
	for _, okSQL := range []string{
		"LOCK TABLES lock_probe WRITE",
		"LOCK TABLES lock_probe READ",
		"LOCK TABLES lock_probe READ LOCAL",
		"UNLOCK TABLES",
	} {
		if _, err := Parse(okSQL); err != nil {
			t.Fatalf("%s failed unexpectedly: %v", okSQL, err)
		}
	}
}
