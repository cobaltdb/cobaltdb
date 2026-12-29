package test

import (
	"strings"
	"testing"
)

// Unit tests of the MySQL differential comparator (mysqldiff.go). They run
// in the default suite and need no Docker; the live run is
// mysqldiff_live_test.go (build tag mysqldiff).

func sp(s string) *string { return &s }

func i64(v int64) *int64 { return &v }

func rowsObs(rows ...[]*string) *DiffObservation {
	return &DiffObservation{Kind: "query", Columns: []string{"c"}, Types: []string{"VARCHAR"}, Rows: rows}
}

func findingKinds(fs []DiffFinding) []string {
	var out []string
	for _, f := range fs {
		out = append(out, f.Kind)
	}
	return out
}

func hasFinding(fs []DiffFinding, kind, caseID string) bool {
	for _, f := range fs {
		if f.Kind == kind && f.CaseID == caseID && strings.Contains(f.String(), caseID) {
			return true
		}
	}
	return false
}

func TestDiffCompareOrderedAndMultiset(t *testing.T) {
	a := rowsObs([]*string{sp("x")}, []*string{sp("y")})
	b := rowsObs([]*string{sp("y")}, []*string{sp("x")})
	if d := CompareDiffObservations(a, b, "ordered"); d == "" {
		t.Fatal("ordered comparison must see a different row order")
	}
	if d := CompareDiffObservations(a, b, "unordered"); d != "" {
		t.Fatalf("unordered comparison must ignore order, got %q", d)
	}
	// Multisets keep duplicates: {x, x, y} is not {x, y, y}.
	c := rowsObs([]*string{sp("x")}, []*string{sp("x")}, []*string{sp("y")})
	e := rowsObs([]*string{sp("x")}, []*string{sp("y")}, []*string{sp("y")})
	if d := CompareDiffObservations(c, e, "unordered"); d == "" {
		t.Fatal("multiset comparison must keep duplicate counts")
	}
	f := rowsObs([]*string{sp("x")}, []*string{sp("y")})
	if d := CompareDiffObservations(c, f, "unordered"); d == "" {
		t.Fatal("multiset comparison must see a missing duplicate")
	}
}

func TestDiffCompareNullEmptyAndText(t *testing.T) {
	null := rowsObs([]*string{nil})
	empty := rowsObs([]*string{sp("")})
	text := rowsObs([]*string{sp("NULL")})
	for _, order := range []string{"ordered", "unordered"} {
		if CompareDiffObservations(null, empty, order) == "" ||
			CompareDiffObservations(null, text, order) == "" ||
			CompareDiffObservations(empty, text, order) == "" {
			t.Fatalf("%s: NULL, '' and 'NULL' must all differ", order)
		}
		if d := CompareDiffObservations(null, rowsObs([]*string{nil}), order); d != "" {
			t.Fatalf("%s: NULL must equal NULL, got %q", order, d)
		}
	}
}

func TestDiffCompareErrorsWarningsAffected(t *testing.T) {
	e1 := &DiffObservation{Kind: "exec", Error: &DiffError{Code: 1062, SQLState: "23000", Message: "a"}}
	e2 := &DiffObservation{Kind: "exec", Error: &DiffError{Code: 1062, SQLState: "23000", Message: "different text"}}
	if d := CompareDiffObservations(e1, e2, ""); d != "" {
		t.Fatalf("error messages are recorded, not compared; got %q", d)
	}
	e3 := &DiffObservation{Kind: "exec", Error: &DiffError{Code: 1062, SQLState: "HY000"}}
	if CompareDiffObservations(e1, e3, "") == "" {
		t.Fatal("SQLSTATE difference must be seen")
	}
	e4 := &DiffObservation{Kind: "exec", Error: &DiffError{Code: 1064, SQLState: "23000"}}
	if CompareDiffObservations(e1, e4, "") == "" {
		t.Fatal("error code difference must be seen")
	}
	ok := &DiffObservation{Kind: "exec", Affected: i64(0)}
	if CompareDiffObservations(e1, ok, "") == "" {
		t.Fatal("error vs success must be seen")
	}

	w1 := &DiffObservation{Kind: "exec", Affected: i64(0), Warnings: []DiffWarning{{Level: "Warning", Code: 1062}}}
	w0 := &DiffObservation{Kind: "exec", Affected: i64(0)}
	if CompareDiffObservations(w1, w0, "") == "" {
		t.Fatal("a missing warning must be seen")
	}
	wn := &DiffObservation{Kind: "exec", Affected: i64(0), Warnings: []DiffWarning{{Level: "Note", Code: 1062}}}
	if CompareDiffObservations(w1, wn, "") == "" {
		t.Fatal("a warning level difference must be seen")
	}

	a2 := &DiffObservation{Kind: "exec", Affected: i64(2)}
	a3 := &DiffObservation{Kind: "exec", Affected: i64(3)}
	if CompareDiffObservations(a2, a3, "") == "" {
		t.Fatal("an affected-row difference must be seen")
	}
	if CompareDiffObservations(a2, &DiffObservation{Kind: "exec"}, "") == "" {
		t.Fatal("a missing affected-row count must be seen")
	}

	t1 := rowsObs([]*string{sp("1")})
	t2 := rowsObs([]*string{sp("1")})
	t2.Types = []string{"BIGINT"}
	if CompareDiffObservations(t1, t2, "ordered") == "" {
		t.Fatal("a column type difference must be seen")
	}
	// A per-side expectation pins column types when it gives them.
	if d := matchDiffExpect(&DiffExpect{Types: []string{"INT"}, Rows: [][]*string{{sp("1")}}}, t2, "ordered", "query"); d == "" {
		t.Fatal("a pinned column type must be checked")
	}
	if d := matchDiffExpect(&DiffExpect{Types: []string{"BIGINT"}, Rows: [][]*string{{sp("1")}}}, t2, "ordered", "query"); d != "" {
		t.Fatalf("a matching pinned column type: %s", d)
	}
	n2 := rowsObs([]*string{sp("1")})
	n2.Columns = []string{"d"}
	if CompareDiffObservations(t1, n2, "ordered") == "" {
		t.Fatal("a column name difference must be seen")
	}
}

func sameCase() DiffCase {
	return DiffCase{
		ID: "T-SAME", Task: "P01", Description: "same",
		Steps: []DiffStep{
			{SQL: "UPDATE t SET v = 1", Expect: &DiffExpect{Affected: i64(2)}},
			{SQL: "INSERT IGNORE INTO t VALUES (1)", Expect: &DiffExpect{Affected: i64(0), Warnings: []DiffWarning{{Level: "Warning", Code: 1062}}}},
			{SQL: "SELECT c FROM t", Order: "unordered", Expect: &DiffExpect{Rows: [][]*string{{sp("a")}, {nil}}}},
		},
	}
}

func sameObs() []*DiffObservation {
	return []*DiffObservation{
		{Kind: "exec", Affected: i64(2)},
		{Kind: "exec", Affected: i64(0), Warnings: []DiffWarning{{Level: "Warning", Code: 1062, Message: "dup"}}},
		{Kind: "query", Columns: []string{"c"}, Types: []string{"VARCHAR"}, Rows: [][]*string{{nil}, {sp("a")}}},
	}
}

func TestDiffEvaluateSameCasePasses(t *testing.T) {
	c := sameCase()
	if fs := EvaluateDiffCase(c, sameObs(), sameObs()); len(fs) != 0 {
		t.Fatalf("expected no findings, got %v", fs)
	}
}

func TestDiffEvaluateWarningMismatch(t *testing.T) {
	c := sameCase()
	cob := sameObs()
	cob[1].Warnings = nil
	fs := EvaluateDiffCase(c, sameObs(), cob)
	if !hasFinding(fs, DiffUnexpectedDifference, "T-SAME") || !hasFinding(fs, DiffExpectationMismatch, "T-SAME") {
		t.Fatalf("a warning mismatch must be an unexpected difference and expectation mismatch naming the case, got %v", fs)
	}
}

func TestDiffEvaluateAffectedMismatch(t *testing.T) {
	c := sameCase()
	cob := sameObs()
	cob[0].Affected = i64(1)
	fs := EvaluateDiffCase(c, sameObs(), cob)
	if !hasFinding(fs, DiffUnexpectedDifference, "T-SAME") {
		t.Fatalf("an affected-row mismatch must be reported, got %v", fs)
	}
	if fs[0].Step != 1 {
		t.Fatalf("finding must name step 1, got %d", fs[0].Step)
	}
}

func TestDiffEvaluateBothWrongIsExpectationMismatch(t *testing.T) {
	// Both sides agree but differ from the fixture: the case must fail.
	c := sameCase()
	my, cob := sameObs(), sameObs()
	my[2].Rows = [][]*string{{sp("a")}}
	cob[2].Rows = [][]*string{{sp("a")}}
	fs := EvaluateDiffCase(c, my, cob)
	if !hasFinding(fs, DiffExpectationMismatch, "T-SAME") {
		t.Fatalf("agreeing sides that miss the expectation must fail, got %v", fs)
	}
}

func knownCase() DiffCase {
	return DiffCase{
		ID: "T-KNOWN", Task: "#9", Description: "known",
		Steps: []DiffStep{
			{SQL: "SELECT label, COUNT(*) FROM g", Order: "ordered",
				MySQL:    &DiffExpect{Error: &DiffError{Code: 1140, SQLState: "42000"}, Warnings: []DiffWarning{{Level: "Error", Code: 1140}}},
				CobaltDB: &DiffExpect{Rows: [][]*string{{sp("one"), sp("2")}}}},
		},
	}
}

func TestDiffEvaluateKnownDifference(t *testing.T) {
	c := knownCase()
	my := []*DiffObservation{{Kind: "query", Error: &DiffError{Code: 1140, SQLState: "42000"}, Warnings: []DiffWarning{{Level: "Error", Code: 1140}}}}
	cob := []*DiffObservation{{Kind: "query", Columns: []string{"label", "COUNT(*)"}, Types: []string{"VARCHAR", "BIGINT"}, Rows: [][]*string{{sp("one"), sp("2")}}}}
	if fs := EvaluateDiffCase(c, my, cob); len(fs) != 0 {
		t.Fatalf("a pinned difference observed as pinned must pass, got %v", fs)
	}
	// CobaltDB converging on MySQL's answer is reported, not accepted.
	fs := EvaluateDiffCase(c, my, my)
	if !hasFinding(fs, DiffUnexpectedConvergence, "T-KNOWN") {
		t.Fatalf("convergence must be reported, got %v", fs)
	}
	// A changed CobaltDB answer is a mismatch naming the case.
	other := []*DiffObservation{{Kind: "query", Columns: []string{"label", "COUNT(*)"}, Types: []string{"VARCHAR", "BIGINT"}, Rows: [][]*string{{sp("two"), sp("2")}}}}
	fs = EvaluateDiffCase(c, my, other)
	if !hasFinding(fs, DiffExpectationMismatch, "T-KNOWN") {
		t.Fatalf("a changed answer must be reported, got %v", fs)
	}
}

func TestDiffEvaluateMissingEvidenceAndInfra(t *testing.T) {
	c := sameCase()
	short := sameObs()[:2]
	fs := EvaluateDiffCase(c, sameObs(), short)
	if !hasFinding(fs, DiffMissingEvidence, "T-SAME") {
		t.Fatalf("a missing observation must be reported, got %v", fs)
	}
	noWarn := sameObs()
	noWarn[0].WarningsErr = "SHOW WARNINGS failed"
	fs = EvaluateDiffCase(c, sameObs(), noWarn)
	if !hasFinding(fs, DiffMissingEvidence, "T-SAME") {
		t.Fatalf("unread warnings must be missing evidence, got %v", fs)
	}
	timeout := sameObs()
	timeout[0] = &DiffObservation{Kind: "exec", Infra: "timeout after 10s"}
	fs = EvaluateDiffCase(c, timeout, sameObs())
	if !hasFinding(fs, DiffInfra, "T-SAME") {
		t.Fatalf("a timeout must be an infrastructure finding, got %v", findingKinds(fs))
	}
}

func TestDiffFixtureValidation(t *testing.T) {
	good := DiffFixture{Cases: []DiffCase{sameCase(), knownCase()}}
	if err := ValidateDiffFixture(good); err != nil {
		t.Fatalf("valid fixture refused: %v", err)
	}
	bad := []struct {
		name string
		edit func(*DiffFixture)
	}{
		{"duplicate id", func(f *DiffFixture) { f.Cases[1].ID = f.Cases[0].ID }},
		{"query without order", func(f *DiffFixture) { f.Cases[0].Steps[2].Order = "" }},
		{"exec without affected", func(f *DiffFixture) { f.Cases[0].Steps[0].Expect.Affected = nil }},
		{"one side only", func(f *DiffFixture) { f.Cases[1].Steps[0].CobaltDB = nil }},
		{"both kinds", func(f *DiffFixture) { f.Cases[1].Steps[0].Expect = &DiffExpect{} }},
		{"unknown conn", func(f *DiffFixture) { f.Cases[0].Steps[0].Conn = "c" }},
		{"no steps", func(f *DiffFixture) { f.Cases[0].Steps = nil }},
		{"no expectation", func(f *DiffFixture) { f.Cases[0].Steps[0].Expect = nil }},
		{"no task", func(f *DiffFixture) { f.Cases[0].Task = "" }},
	}
	for _, tc := range bad {
		f := DiffFixture{Cases: []DiffCase{sameCase(), knownCase()}}
		tc.edit(&f)
		if err := ValidateDiffFixture(f); err == nil {
			t.Errorf("%s: fixture accepted", tc.name)
		}
	}
}

func TestDiffStepKind(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT 1":                               "query",
		"  with c as (select 1) select * from c": "query",
		"SHOW WARNINGS":                          "query",
		"(SELECT 1)":                             "query",
		"INSERT INTO t VALUES (1)":               "exec",
		"START TRANSACTION":                      "exec",
		"/* c */ SELECT 1":                       "query",
	} {
		if got := (DiffStep{SQL: sql}).StepKind(); got != want {
			t.Errorf("%q: kind %s, want %s", sql, got, want)
		}
	}
	if got := (DiffStep{SQL: "CALL p()", Kind: "query"}).StepKind(); got != "query" {
		t.Errorf("explicit kind ignored: %s", got)
	}
}

// The baseline fixture is the roadmap's live comparison: every one of its
// nine differences is pinned with per-side expectations until its task
// closes it, after which the case expects the same behavior from both
// servers; positive cases show the comparator reads warnings and affected
// rows.
func TestDiffBaselineFixtureCoversRoadmap(t *testing.T) {
	f, err := LoadDiffFixture("testdata/mysqldiff/mysql84_baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateDiffFixture(f); err != nil {
		t.Fatal(err)
	}
	known := map[string]string{
		"P01-INTEGER-RANGE":     "#12",
		"P01-DEFAULT-COLLATION": "#13",
		"P01-SCHEMA-NAMESPACE":  "#14",
		"P01-REPEATABLE-READ":   "#15-18",
		"P01-ST-UNION":          "#28",
	}
	// Roadmap items closed since: their cases now expect one answer from
	// both servers.
	closedCases := map[string]bool{"P01-INTEGER-RANGE": true, "P01-DEFAULT-COLLATION": true, "P01-REPEATABLE-READ": true, "P01-ST-UNION": true}
	byID := map[string]DiffCase{}
	for _, c := range f.Cases {
		byID[c.ID] = c
	}
	for id, task := range known {
		c, ok := byID[id]
		if !ok {
			t.Errorf("roadmap case %s missing", id)
			continue
		}
		if c.Task != task {
			t.Errorf("%s: task %s, want %s", id, c.Task, task)
		}
		if c.KnownDifference() != !closedCases[id] {
			t.Errorf("%s: per-side difference %v, want %v", id, c.KnownDifference(), !closedCases[id])
		}
	}
	var sawWarning, sawAffected, sawMultiset, sawTwoConns bool
	for _, c := range f.Cases {
		for _, s := range c.Steps {
			if s.Conn == "b" {
				sawTwoConns = true
			}
			if s.Expect == nil {
				continue
			}
			if len(s.Expect.Warnings) > 0 && s.Expect.Error == nil {
				sawWarning = true
			}
			if s.Expect.Affected != nil && *s.Expect.Affected > 1 {
				sawAffected = true
			}
			if s.Order == "unordered" && len(s.Expect.Rows) > 1 {
				sawMultiset = true
			}
		}
	}
	if !sawWarning || !sawAffected || !sawMultiset || !sawTwoConns {
		t.Fatalf("baseline lacks observation cases: warning=%v affected=%v multiset=%v twoConns=%v",
			sawWarning, sawAffected, sawMultiset, sawTwoConns)
	}
	closed := map[string]string{
		"P01-AGG-1140":                    "#9",
		"P01-UNIQUE-PREFIX":               "#10",
		"P01-DEEP-CORRELATION":            "#11",
		"P02-INSERT-IGNORE-DUP-WARNING":   "#34",
		"P02-USING-MERGED-CORRELATION":    "#37",
		"P02-FORWARD-ALIAS-1247":          "#38",
		"P02-USING-THIRD-SOURCE-1052":     "#42",
		"P02-USING-MERGED-ALIAS-CAPTURE":  "#44",
		"P02-QUALIFIED-OUTER-FALLBACK":    "#47",
		"P02-ROUTINE-SQL-MODE":            "#9",
		"P02-USING-OPERAND-1052":          "#46",
		"P02-OUTER-REF-NOT-ORDINAL":       "#48",
		"P02-NUMERIC-LITERAL-NOT-ORDINAL": "#52",
		"P01-PERFORMANCE-SCHEMA":          "#22",
		"P01-SUBQUERY-OUTER-TYPES":        "#36",
	}
	for id, task := range closed {
		c, ok := byID[id]
		if !ok || c.Task != task || c.KnownDifference() {
			t.Errorf("closed roadmap case %s: present %v, task %s (want %s), still pinned %v", id, ok, c.Task, task, c.KnownDifference())
		}
	}
	if byID["P01-POSITIVE-GROUP-BY-PK"].KnownDifference() {
		t.Fatal("the positive case must expect identical results")
	}
}
