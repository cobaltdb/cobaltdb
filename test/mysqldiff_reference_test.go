package test

import (
	"strings"
	"testing"
)

// Unit tests of reference selection (mysqldiff_reference.go): which MySQL
// release a live run compares against, how its identity is checked, and how
// per-version expectations resolve. No Docker.

func TestDiffReferenceSelection(t *testing.T) {
	def, err := DiffReferenceByName("")
	if err != nil || def.Name != "8.4" {
		t.Fatalf("default reference: %+v, %v", def, err)
	}
	if !strings.Contains(def.Image, "dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5") {
		t.Fatalf("8.4 must keep its pinned image, got %s", def.Image)
	}
	old, err := DiffReferenceByName("8.0")
	if err != nil || old.Name != "8.0" || old.VersionPrefix != "8.0." {
		t.Fatalf("8.0 reference: %+v, %v", old, err)
	}
	if !strings.Contains(old.Image, "7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b") {
		t.Fatalf("8.0 must use the 8.0.46 index, got %s", old.Image)
	}
	for _, bad := range []string{"8.1", "8", "5.7", "8.4.13", "latest"} {
		if _, err := DiffReferenceByName(bad); err == nil {
			t.Errorf("reference %q accepted", bad)
		}
	}
}

func TestDiffReferenceIdentity(t *testing.T) {
	missing := &DiffError{Code: 1305, SQLState: "42000"}
	cases := []struct {
		name    string
		ref     string
		version *string
		update  *string
		updErr  *DiffError
		want    string // exact version, "" = refused
	}{
		{"8.4.13 with update", "8.4", sp("8.4.13"), sp("8.4.13.1"), nil, "8.4.13.1"},
		{"8.4.13 without update", "8.4", sp("8.4.13"), nil, missing, ""},
		{"8.4.12 before VERSION_WITH_UPDATE", "8.4", sp("8.4.12"), nil, missing, "8.4.12"},
		{"8.4 update not of this version", "8.4", sp("8.4.13"), sp("8.4.14.0"), nil, ""},
		{"8.4 wrong series", "8.4", sp("8.0.46"), nil, missing, ""},
		{"8.0.46 without update", "8.0", sp("8.0.46"), nil, missing, "8.0.46"},
		{"8.0 with an update function", "8.0", sp("8.0.46"), sp("8.0.46.0"), nil, ""},
		{"8.0 update failing otherwise", "8.0", sp("8.0.46"), nil, &DiffError{Code: 2013, SQLState: "HY000"}, ""},
		// Observed on 8.0.46 without a default database: the function lookup
		// fails before it can say the function does not exist.
		{"8.0 update without a database", "8.0", sp("8.0.46"), nil, &DiffError{Code: 1046, SQLState: "3D000"}, ""},
		{"8.0 wrong series", "8.0", sp("8.4.13"), sp("8.4.13.1"), nil, ""},
		{"no version", "8.0", nil, nil, missing, ""},
		{"suffix after patch", "8.0", sp("8.0.46-log"), nil, missing, "8.0.46-log"},
	}
	for _, tc := range cases {
		ref, err := DiffReferenceByName(tc.ref)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ref.CheckIdentity(tc.version, tc.update, tc.updErr)
		if tc.want == "" {
			if err == nil {
				t.Errorf("%s: accepted as %q", tc.name, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s: got %q, %v; want %q", tc.name, got, err, tc.want)
		}
	}
}

func versionedCase() DiffCase {
	return DiffCase{
		ID: "T-VERSIONED", Task: "#8", Description: "versioned",
		Steps: []DiffStep{
			// Same on 8.4 and CobaltDB; MySQL 8.0 accepts what 8.4 rejects.
			{SQL: "CREATE TABLE kw (qualify INT)",
				Expect:        &DiffExpect{Error: &DiffError{Code: 1064, SQLState: "42000"}},
				MySQLVersions: map[string]*DiffExpect{"8.0": {Affected: i64(0)}}},
			// A pinned difference on 8.4 that 8.0 shares with CobaltDB.
			{SQL: "SELECT 1", Order: "ordered",
				MySQL:         &DiffExpect{Rows: [][]*string{{sp("a")}}},
				CobaltDB:      &DiffExpect{Rows: [][]*string{{sp("b")}}},
				MySQLVersions: map[string]*DiffExpect{"8.0": {Rows: [][]*string{{sp("b")}}}}},
		},
	}
}

func TestDiffResolveVersionedSteps(t *testing.T) {
	c := versionedCase()
	r84 := ResolveDiffCase(c, "8.4")
	if s := r84.Steps[0]; s.Expect == nil || s.MySQL != nil || s.MySQLVersions != nil {
		t.Fatalf("8.4 step 1 must keep its shared expectation: %+v", s)
	}
	if s := r84.Steps[1]; s.MySQL == nil || s.CobaltDB == nil || s.Expect != nil {
		t.Fatalf("8.4 step 2 must stay a pinned difference: %+v", s)
	}
	r80 := ResolveDiffCase(c, "8.0")
	s := r80.Steps[0]
	if s.Expect != nil || s.MySQL == nil || s.CobaltDB == nil {
		t.Fatalf("8.0 step 1 must become a pinned difference: %+v", s)
	}
	if s.MySQL.Affected == nil || *s.MySQL.Affected != 0 || s.CobaltDB.Error == nil || s.CobaltDB.Error.Code != 1064 {
		t.Fatalf("8.0 step 1 sides wrong: mysql %+v cobaltdb %+v", s.MySQL, s.CobaltDB)
	}
	s = r80.Steps[1]
	if s.Expect == nil || s.MySQL != nil || len(s.Expect.Rows) != 1 || *s.Expect.Rows[0][0] != "b" {
		t.Fatalf("8.0 step 2 must become a shared expectation: %+v", s)
	}
	// The source case is not changed by resolving it.
	if c.Steps[0].Expect == nil || c.Steps[0].MySQL != nil {
		t.Fatal("ResolveDiffCase changed its input")
	}

	// Evaluation of the resolved case: on 8.0 MySQL accepting and CobaltDB
	// refusing is the pinned difference, and agreement is convergence.
	ok := &DiffObservation{Kind: "exec", Affected: i64(0)}
	refused := &DiffObservation{Kind: "exec", Error: &DiffError{Code: 1064, SQLState: "42000"}}
	b := &DiffObservation{Kind: "query", Columns: []string{"1"}, Types: []string{"BIGINT"}, Rows: [][]*string{{sp("b")}}}
	if fs := EvaluateDiffCase(r80, []*DiffObservation{ok, b}, []*DiffObservation{refused, b}); len(fs) != 0 {
		t.Fatalf("8.0 observations as pinned must pass: %v", fs)
	}
	fs := EvaluateDiffCase(r80, []*DiffObservation{refused, b}, []*DiffObservation{refused, b})
	if !hasFinding(fs, DiffUnexpectedConvergence, "T-VERSIONED") || !hasFinding(fs, DiffExpectationMismatch, "T-VERSIONED") {
		t.Fatalf("8.0 MySQL refusing must be reported: %v", fs)
	}
	// The 8.4 expectation applied to an 8.0 run must fail.
	fs = EvaluateDiffCase(r84, []*DiffObservation{ok, b}, []*DiffObservation{refused, b})
	if len(fs) == 0 {
		t.Fatal("8.0 observations evaluated against 8.4 expectations passed")
	}
}

func TestDiffValidateVersionedSteps(t *testing.T) {
	if err := ValidateDiffFixture(DiffFixture{Cases: []DiffCase{versionedCase()}}); err != nil {
		t.Fatalf("valid versioned fixture refused: %v", err)
	}
	bad := []struct {
		name string
		edit func(*DiffCase)
	}{
		{"unknown version", func(c *DiffCase) { c.Steps[0].MySQLVersions["8.1"] = &DiffExpect{Affected: i64(0)} }},
		{"override of the default reference", func(c *DiffCase) { c.Steps[0].MySQLVersions["8.4"] = &DiffExpect{Affected: i64(0)} }},
		{"nil override", func(c *DiffCase) { c.Steps[0].MySQLVersions["8.0"] = nil }},
		{"override without affected rows", func(c *DiffCase) { c.Steps[0].MySQLVersions["8.0"] = &DiffExpect{} }},
		{"override with an order rule missing", func(c *DiffCase) { c.Steps[1].Order = "" }},
	}
	for _, tc := range bad {
		c := versionedCase()
		tc.edit(&c)
		if err := ValidateDiffFixture(DiffFixture{Cases: []DiffCase{c}}); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

// The baseline fixture runs on both references: the roadmap's nine cases
// behave alike on 8.0.46 and 8.4 (no overrides), stay pinned until their
// task closes them and then expect one behavior on both, and the version
// cases pin a per-version MySQL answer where the releases differ.
func TestDiffBaselineFixtureVersionCases(t *testing.T) {
	f, err := LoadDiffFixture("testdata/mysqldiff/mysql84_baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]DiffCase{}
	for _, c := range f.Cases {
		byID[c.ID] = c
	}
	overridden := func(c DiffCase) bool {
		for _, s := range c.Steps {
			if len(s.MySQLVersions) > 0 {
				return true
			}
		}
		return false
	}
	for _, id := range []string{"P01-AGG-1140", "P01-UNIQUE-PREFIX", "P01-DEEP-CORRELATION", "P02-INSERT-IGNORE-DUP-WARNING", "P02-USING-MERGED-CORRELATION", "P02-FORWARD-ALIAS-1247", "P02-USING-THIRD-SOURCE-1052", "P02-USING-MERGED-ALIAS-CAPTURE", "P02-QUALIFIED-OUTER-FALLBACK", "P02-ROUTINE-SQL-MODE", "P02-USING-OPERAND-1052", "P02-OUTER-REF-NOT-ORDINAL", "P02-NUMERIC-LITERAL-NOT-ORDINAL",
		"P01-PERFORMANCE-SCHEMA", "P01-SUBQUERY-OUTER-TYPES",
		// Closed by #12 (32-bit INTEGER), #13 (default collation), #15-18
		// (REPEATABLE-READ default) and #28 (ST_Union output).
		"P01-INTEGER-RANGE", "P01-DEFAULT-COLLATION", "P01-REPEATABLE-READ", "P01-ST-UNION"} {
		c := byID[id]
		if overridden(c) {
			t.Errorf("%s: closed roadmap case has a per-version override", id)
		}
		for _, ref := range DiffReferenceNames() {
			if ResolveDiffCase(c, ref).KnownDifference() {
				t.Errorf("%s: closed case still pinned on MySQL %s", id, ref)
			}
		}
	}
	for _, id := range []string{"P01-SCHEMA-NAMESPACE"} {
		c := byID[id]
		if overridden(c) {
			t.Errorf("%s: roadmap case has a per-version override", id)
		}
		for _, ref := range DiffReferenceNames() {
			if !ResolveDiffCase(c, ref).KnownDifference() {
				t.Errorf("%s: no pinned difference on MySQL %s", id, ref)
			}
		}
	}
	for id, task := range map[string]string{
		"P01-V84-AUTH-DEFAULTS":     "#20",
		"P01-V84-REMOVED-VARIABLES": "#32",
		"P01-V84-RESERVED-WORDS":    "#32",
		"P01-V84-SYNTAX-REMOVALS":   "#32",
		"P01-V84-DDL-RESTRICTIONS":  "#32",
	} {
		c, ok := byID[id]
		if !ok {
			t.Errorf("version case %s missing", id)
			continue
		}
		if c.Task != task || !overridden(c) {
			t.Errorf("%s: task %s (want %s), 8.0 override %v", id, c.Task, task, overridden(c))
		}
	}
	if c, ok := byID["P01-V8X-SAME-ON-BOTH"]; !ok || overridden(c) || ResolveDiffCase(c, "8.0").KnownDifference() {
		t.Error("P01-V8X-SAME-ON-BOTH must expect the same behavior everywhere")
	}
	if last := f.Cases[len(f.Cases)-1].ID; last != "P01-OBS-FRESH-SESSION" {
		t.Errorf("the fresh-session control must run last, got %s", last)
	}
}
