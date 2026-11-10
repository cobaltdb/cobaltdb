package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Texts stored by older versions hold the simple CASE's comparison twice;
// loading reads them as the CASE they were written from.
func TestRepairStoredSimpleCase(t *testing.T) {
	td := &TableDef{Columns: []ColumnDef{{Name: "a"}, {Name: "c", Generated: "CASE `a` WHEN (`a` = 1) THEN 'one' ELSE 'x' END"}},
		Checks: []CheckDef{{CheckStr: "CASE a WHEN (a = 5) THEN 0 ELSE 1 END = 1"}}}
	repairStoredCaseTexts(td)
	if got := td.Columns[1].Generated; got != "CASE a WHEN 1 THEN 'one' ELSE 'x' END" {
		t.Errorf("generated = %s", got)
	}
	if got := td.Checks[0].CheckStr; got != "(CASE a WHEN 5 THEN 0 ELSE 1 END = 1)" {
		t.Errorf("check = %s", got)
	}
	// A searched CASE is left alone.
	e, _ := query.ParseExpression("CASE WHEN a = (a = 1) THEN 1 END")
	if repairSimpleCase(e) {
		t.Error("searched CASE repaired")
	}
}
