package test

// MySQL differential comparator: the fixture format and the pure comparison
// logic of the MySQL 8.4 baseline (docs/agents/mysql-8.x-compatibility-roadmap.md,
// P01). The live runner that starts both servers and records observations is
// mysqldiff_live_test.go (build tag mysqldiff); see
// testdata/mysqldiff/README.md for the invocation.

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Finding kinds. Every finding fails the run.
const (
	// DiffUnexpectedDifference: a step expected to behave the same on both
	// servers did not.
	DiffUnexpectedDifference = "unexpected-difference"
	// DiffExpectationMismatch: a server's observation differs from what the
	// fixture pins for it.
	DiffExpectationMismatch = "expectation-mismatch"
	// DiffUnexpectedConvergence: a pinned difference was not observed (both
	// servers behaved the same).
	DiffUnexpectedConvergence = "unexpected-convergence"
	// DiffMissingEvidence: an observation, or part of one, was not recorded.
	DiffMissingEvidence = "missing-evidence"
	// DiffInfra: the statement did not complete (timeout, lost connection,
	// a driver failure that is not a server error).
	DiffInfra = "infrastructure"
)

// DiffFixture is a list of cases run in order on fresh connections.
type DiffFixture struct {
	Comment string     `json:"comment,omitempty"`
	Cases   []DiffCase `json:"cases"`
}

// DiffCase is one stable-ID comparison. Its steps run in order; a step
// names the connection it runs on ("a", the default, or "b"), and each step
// completes before the next starts (the runner's barrier).
type DiffCase struct {
	ID          string     `json:"id"`
	Task        string     `json:"task"`
	Description string     `json:"description"`
	Steps       []DiffStep `json:"steps"`
}

// DiffStep is one statement and what it must show. Exactly one of Expect
// (both servers, which must also agree with each other) or the pair
// MySQL/CobaltDB (a pinned difference: each side must match its own, and
// the two observations must differ) is set.
type DiffStep struct {
	Conn      string      `json:"conn,omitempty"`
	SQL       string      `json:"sql"`
	Kind      string      `json:"kind,omitempty"`  // query | exec; default from the first keyword
	Order     string      `json:"order,omitempty"` // query steps: ordered | unordered (multiset)
	TimeoutMS int         `json:"timeout_ms,omitempty"`
	Expect    *DiffExpect `json:"expect,omitempty"`
	MySQL     *DiffExpect `json:"mysql,omitempty"`
	CobaltDB  *DiffExpect `json:"cobaltdb,omitempty"`
	// MySQLVersions replaces the MySQL side for another reference than
	// the default (8.4), keyed by reference name ("8.0"); see
	// ResolveDiffStep.
	MySQLVersions map[string]*DiffExpect `json:"mysql_versions,omitempty"`
}

// DiffExpect pins an observation. Absent rows and warnings mean none; an
// error means the statement must fail with that code and SQLSTATE; a
// successful exec step must pin its affected rows. Columns and Types, when
// given, must match the result's column names and DatabaseTypeName types
// (shared steps compare both sides' types anyway; Types lets a per-side
// step pin a metadata difference).
type DiffExpect struct {
	Error    *DiffError    `json:"error,omitempty"`
	Columns  []string      `json:"columns,omitempty"`
	Types    []string      `json:"types,omitempty"`
	Rows     [][]*string   `json:"rows,omitempty"`
	Affected *int64        `json:"affected,omitempty"`
	Warnings []DiffWarning `json:"warnings,omitempty"`
}

// DiffError is a server error. Message is recorded for diagnosis but never
// compared: the comparison covers the numeric code and SQLSTATE.
type DiffError struct {
	Code     uint16 `json:"code"`
	SQLState string `json:"sqlstate"`
	Message  string `json:"message,omitempty"`
}

// DiffWarning is one SHOW WARNINGS row. Level and code are compared, in
// order; the message is recorded only.
type DiffWarning struct {
	Level   string `json:"level"`
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

// DiffObservation is what one server did for one step.
type DiffObservation struct {
	Kind        string        `json:"kind"`
	Error       *DiffError    `json:"error,omitempty"`
	Columns     []string      `json:"columns,omitempty"`
	Types       []string      `json:"types,omitempty"`
	Rows        [][]*string   `json:"rows,omitempty"`
	Affected    *int64        `json:"affected,omitempty"`
	Warnings    []DiffWarning `json:"warnings,omitempty"`
	WarningsErr string        `json:"warnings_error,omitempty"`
	Infra       string        `json:"infra,omitempty"`
	ElapsedMS   int64         `json:"elapsed_ms"`
}

// DiffFinding is one reason a case failed.
type DiffFinding struct {
	CaseID string `json:"case"`
	Step   int    `json:"step"` // 1-based; 0 for the whole case
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

func (f DiffFinding) String() string {
	return fmt.Sprintf("case %s step %d: %s: %s", f.CaseID, f.Step, f.Kind, f.Detail)
}

// KnownDifference reports whether the case pins a per-side difference.
func (c DiffCase) KnownDifference() bool {
	for _, s := range c.Steps {
		if s.MySQL != nil || s.CobaltDB != nil {
			return true
		}
	}
	return false
}

// StepKind is query (rows are read) or exec (affected rows are read).
func (s DiffStep) StepKind() string {
	if s.Kind != "" {
		return s.Kind
	}
	text := strings.TrimSpace(s.SQL)
	for strings.HasPrefix(text, "/*") {
		end := strings.Index(text, "*/")
		if end < 0 {
			break
		}
		text = strings.TrimSpace(text[end+2:])
	}
	if strings.HasPrefix(text, "(") {
		return "query"
	}
	word := strings.ToUpper(strings.FieldsFunc(text+" ", func(r rune) bool {
		return r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '('
	})[0])
	switch word {
	case "SELECT", "WITH", "SHOW", "VALUES", "TABLE", "EXPLAIN", "DESC", "DESCRIBE":
		return "query"
	}
	return "exec"
}

// ConnName is the step's connection label.
func (s DiffStep) ConnName() string {
	if s.Conn == "" {
		return "a"
	}
	return s.Conn
}

// LoadDiffFixture reads a fixture file, refusing unknown fields.
func LoadDiffFixture(path string) (DiffFixture, error) {
	var f DiffFixture
	data, err := os.ReadFile(path) // #nosec G304 -- fixture path chosen by the developer running the suite
	if err != nil {
		return f, err
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return f, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

// ValidateDiffFixture refuses fixtures whose cases could pass without
// evidence: missing IDs or tasks, steps without expectations, query steps
// without an order rule, successful exec steps without affected rows, or a
// pinned difference with only one side.
func ValidateDiffFixture(f DiffFixture) error {
	if len(f.Cases) == 0 {
		return fmt.Errorf("fixture has no cases")
	}
	seen := map[string]bool{}
	for _, c := range f.Cases {
		if c.ID == "" {
			return fmt.Errorf("case without id")
		}
		if seen[c.ID] {
			return fmt.Errorf("duplicate case id %s", c.ID)
		}
		seen[c.ID] = true
		if c.Task == "" {
			return fmt.Errorf("case %s: no owning task", c.ID)
		}
		if len(c.Steps) == 0 {
			return fmt.Errorf("case %s: no steps", c.ID)
		}
		for i, s := range c.Steps {
			if err := validateDiffVersions(s); err != nil {
				return fmt.Errorf("case %s step %d: %w", c.ID, i+1, err)
			}
			// Every reference must see a valid step.
			for _, ref := range DiffReferenceNames() {
				if err := validateDiffStep(ResolveDiffStep(s, ref)); err != nil {
					return fmt.Errorf("case %s step %d (MySQL %s): %w", c.ID, i+1, ref, err)
				}
			}
		}
	}
	return nil
}

func validateDiffStep(s DiffStep) error {
	if strings.TrimSpace(s.SQL) == "" {
		return fmt.Errorf("empty sql")
	}
	if s.ConnName() != "a" && s.ConnName() != "b" {
		return fmt.Errorf("unknown connection %q", s.Conn)
	}
	kind := s.StepKind()
	if kind != "query" && kind != "exec" {
		return fmt.Errorf("unknown kind %q", kind)
	}
	if kind == "query" && s.Order != "ordered" && s.Order != "unordered" {
		return fmt.Errorf("query step needs order ordered or unordered")
	}
	if kind == "exec" && s.Order != "" {
		return fmt.Errorf("exec step with an order rule")
	}
	var expects []*DiffExpect
	switch {
	case s.Expect != nil && (s.MySQL != nil || s.CobaltDB != nil):
		return fmt.Errorf("expect and per-side expectations together")
	case s.Expect != nil:
		expects = []*DiffExpect{s.Expect}
	case s.MySQL != nil && s.CobaltDB != nil:
		expects = []*DiffExpect{s.MySQL, s.CobaltDB}
	case s.MySQL != nil || s.CobaltDB != nil:
		return fmt.Errorf("a pinned difference needs both mysql and cobaltdb expectations")
	default:
		return fmt.Errorf("no expectation")
	}
	for _, e := range expects {
		if e.Error != nil {
			if e.Error.Code == 0 || len(e.Error.SQLState) != 5 {
				return fmt.Errorf("error expectation needs a code and a five-character SQLSTATE")
			}
			if len(e.Rows) > 0 || e.Affected != nil {
				return fmt.Errorf("error expectation with rows or affected rows")
			}
			continue
		}
		if kind == "exec" && e.Affected == nil {
			return fmt.Errorf("successful exec step must pin affected rows")
		}
		if kind == "query" && e.Affected != nil {
			return fmt.Errorf("query step with affected rows")
		}
	}
	return nil
}

// CompareDiffObservations returns "" when two observations are the same
// under the step's order rule, else the first difference. Error messages
// and warning messages are not compared; everything else is.
func CompareDiffObservations(a, b *DiffObservation, order string) string {
	if a.Infra != "" || b.Infra != "" {
		return fmt.Sprintf("infrastructure: %q vs %q", a.Infra, b.Infra)
	}
	if d := compareDiffErrors(a.Error, b.Error); d != "" {
		return d
	}
	if a.Error == nil {
		if d := compareStrings("columns", a.Columns, b.Columns); d != "" {
			return d
		}
		if d := compareStrings("column types", a.Types, b.Types); d != "" {
			return d
		}
		if d := compareDiffRows(a.Rows, b.Rows, order); d != "" {
			return d
		}
		if d := compareAffected(a.Affected, b.Affected); d != "" {
			return d
		}
	}
	return compareDiffWarnings(a.Warnings, b.Warnings)
}

// matchDiffExpect returns "" when the observation shows what e pins.
func matchDiffExpect(e *DiffExpect, o *DiffObservation, order, kind string) string {
	if o.Infra != "" {
		return "infrastructure: " + o.Infra
	}
	if d := compareDiffErrors(e.Error, o.Error); d != "" {
		return "error " + d
	}
	if e.Error == nil {
		if e.Columns != nil {
			if d := compareStrings("columns", e.Columns, o.Columns); d != "" {
				return d
			}
		}
		if e.Types != nil {
			if d := compareStrings("column types", e.Types, o.Types); d != "" {
				return d
			}
		}
		if d := compareDiffRows(e.Rows, o.Rows, order); d != "" {
			return d
		}
		if kind == "exec" {
			if d := compareAffected(e.Affected, o.Affected); d != "" {
				return d
			}
		}
	}
	return compareDiffWarnings(e.Warnings, o.Warnings)
}

func compareDiffErrors(a, b *DiffError) string {
	switch {
	case a == nil && b == nil:
		return ""
	case a == nil:
		return fmt.Sprintf("success vs error %d/%s", b.Code, b.SQLState)
	case b == nil:
		return fmt.Sprintf("error %d/%s vs success", a.Code, a.SQLState)
	case a.Code != b.Code || a.SQLState != b.SQLState:
		return fmt.Sprintf("error %d/%s vs %d/%s", a.Code, a.SQLState, b.Code, b.SQLState)
	}
	return ""
}

func compareStrings(what string, a, b []string) string {
	if len(a) != len(b) {
		return fmt.Sprintf("%s %q vs %q", what, a, b)
	}
	for i := range a {
		if a[i] != b[i] {
			return fmt.Sprintf("%s %q vs %q", what, a, b)
		}
	}
	return ""
}

func compareAffected(a, b *int64) string {
	switch {
	case a == nil && b == nil:
		return ""
	case a == nil || b == nil:
		return fmt.Sprintf("affected rows %s vs %s", fmtAffected(a), fmtAffected(b))
	case *a != *b:
		return fmt.Sprintf("affected rows %d vs %d", *a, *b)
	}
	return ""
}

func fmtAffected(v *int64) string {
	if v == nil {
		return "unrecorded"
	}
	return strconv.FormatInt(*v, 10)
}

func compareDiffWarnings(a, b []DiffWarning) string {
	if len(a) != len(b) {
		return fmt.Sprintf("warnings %s vs %s", fmtWarnings(a), fmtWarnings(b))
	}
	for i := range a {
		if a[i].Level != b[i].Level || a[i].Code != b[i].Code {
			return fmt.Sprintf("warnings %s vs %s", fmtWarnings(a), fmtWarnings(b))
		}
	}
	return ""
}

func fmtWarnings(ws []DiffWarning) string {
	parts := make([]string, len(ws))
	for i, w := range ws {
		parts[i] = w.Level + " " + strconv.Itoa(w.Code)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// diffRowKey encodes a row so NULL, the empty string and the text NULL never collide.
func diffRowKey(row []*string) string {
	var b strings.Builder
	for _, v := range row {
		if v == nil {
			b.WriteString("N;")
			continue
		}
		b.WriteString("S")
		b.WriteString(strconv.Itoa(len(*v)))
		b.WriteString(":")
		b.WriteString(*v)
		b.WriteString(";")
	}
	return b.String()
}

func fmtRows(rows [][]*string) string {
	parts := make([]string, len(rows))
	for i, r := range rows {
		cells := make([]string, len(r))
		for j, v := range r {
			if v == nil {
				cells[j] = "NULL"
			} else {
				cells[j] = strconv.Quote(*v)
			}
		}
		parts[i] = "(" + strings.Join(cells, ", ") + ")"
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// compareDiffRows compares rows in order ("ordered") or as multisets
// (anything else), keeping duplicates.
func compareDiffRows(a, b [][]*string, order string) string {
	ka := make([]string, len(a))
	kb := make([]string, len(b))
	for i, r := range a {
		ka[i] = diffRowKey(r)
	}
	for i, r := range b {
		kb[i] = diffRowKey(r)
	}
	if order != "ordered" {
		sort.Strings(ka)
		sort.Strings(kb)
	}
	same := len(ka) == len(kb)
	for i := 0; same && i < len(ka); i++ {
		same = ka[i] == kb[i]
	}
	if same {
		return ""
	}
	rule := "multiset"
	if order == "ordered" {
		rule = "ordered"
	}
	return fmt.Sprintf("rows (%s) %s vs %s", rule, fmtRows(a), fmtRows(b))
}

// EvaluateDiffCase compares one case's observations (one per step, nil or
// absent when a step was not run) with each other and with the fixture.
func EvaluateDiffCase(c DiffCase, mysql, cobalt []*DiffObservation) []DiffFinding {
	var out []DiffFinding
	add := func(step int, kind, detail string) {
		out = append(out, DiffFinding{CaseID: c.ID, Step: step, Kind: kind, Detail: detail})
	}
	at := func(obs []*DiffObservation, i int) *DiffObservation {
		if i < len(obs) {
			return obs[i]
		}
		return nil
	}
	for i, s := range c.Steps {
		n := i + 1
		my, cob := at(mysql, i), at(cobalt, i)
		evidence := true
		for _, side := range []struct {
			name string
			o    *DiffObservation
		}{{"mysql", my}, {"cobaltdb", cob}} {
			switch {
			case side.o == nil:
				add(n, DiffMissingEvidence, side.name+": step not observed")
				evidence = false
			case side.o.Infra != "":
				add(n, DiffInfra, side.name+": "+side.o.Infra)
				evidence = false
			case side.o.WarningsErr != "":
				add(n, DiffMissingEvidence, side.name+": warnings not read: "+side.o.WarningsErr)
				evidence = false
			case side.o.Error == nil && side.o.Kind == "exec" && side.o.Affected == nil:
				add(n, DiffMissingEvidence, side.name+": affected rows not read")
				evidence = false
			}
		}
		if !evidence {
			continue
		}
		kind := s.StepKind()
		if s.Expect != nil {
			if d := CompareDiffObservations(my, cob, s.Order); d != "" {
				add(n, DiffUnexpectedDifference, "mysql vs cobaltdb: "+d)
			}
			if d := matchDiffExpect(s.Expect, my, s.Order, kind); d != "" {
				add(n, DiffExpectationMismatch, "mysql: expected vs observed: "+d)
			}
			if d := matchDiffExpect(s.Expect, cob, s.Order, kind); d != "" {
				add(n, DiffExpectationMismatch, "cobaltdb: expected vs observed: "+d)
			}
			continue
		}
		if CompareDiffObservations(my, cob, s.Order) == "" {
			add(n, DiffUnexpectedConvergence, "pinned difference not observed: both servers behaved the same")
		}
		if d := matchDiffExpect(s.MySQL, my, s.Order, kind); d != "" {
			add(n, DiffExpectationMismatch, "mysql: expected vs observed: "+d)
		}
		if d := matchDiffExpect(s.CobaltDB, cob, s.Order, kind); d != "" {
			add(n, DiffExpectationMismatch, "cobaltdb: expected vs observed: "+d)
		}
	}
	return out
}
