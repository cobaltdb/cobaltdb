//go:build mysqldiff

package test

// Live MySQL 8.4 differential run (P01, docs/agents/mysql-8.x-compatibility-roadmap.md).
// It starts a fresh, uniquely named MySQL container on a loopback port and a
// freshly built cobaltdb-server on loopback ports with a temporary data
// directory, runs every case of the fixture on both through
// github.com/go-sql-driver/mysql, and fails with the responsible case IDs
// on any unexpected difference, expectation mismatch, convergence of a
// pinned difference, missing evidence or infrastructure failure.
//
//	make mysql-diff-84
//
// See testdata/mysqldiff/README.md for the environment variables.

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	// The MySQL image comes from the reference (mysqldiff_reference.go);
	// MYSQLDIFF_IMAGE overrides it, e.g. with a local image ID for offline
	// runs.
	defaultDiffFixture = "testdata/mysqldiff/mysql84_baseline.json"
	diffDatabase       = "parity_probe"
	diffStepTimeout    = 15 * time.Second
)

type diffSide struct {
	name string
	dsn  string // without database
	db   *sql.DB
}

type diffMeta struct {
	Values     map[string]*string    `json:"values"`
	Errors     map[string]string     `json:"errors,omitempty"`
	ErrorCodes map[string]*DiffError `json:"error_codes,omitempty"`
}

type diffCaseReport struct {
	ID       string             `json:"id"`
	Task     string             `json:"task"`
	Known    bool               `json:"known_difference"`
	Pass     bool               `json:"pass"`
	Findings []DiffFinding      `json:"findings,omitempty"`
	Steps    []DiffStep         `json:"steps"`
	MySQL    []*DiffObservation `json:"mysql"`
	CobaltDB []*DiffObservation `json:"cobaltdb"`
}

type diffReport struct {
	Reference   string                 `json:"reference"`
	Version     string                 `json:"mysql_exact_version"`
	Started     string                 `json:"started"`
	Image       string                 `json:"image"`
	ImageID     string                 `json:"image_id"`
	Fixture     string                 `json:"fixture"`
	GoVersion   string                 `json:"go_version"`
	Driver      string                 `json:"driver"`
	DSNParams   string                 `json:"dsn_params"`
	CobaltDBRev string                 `json:"cobaltdb_revision"`
	Meta        map[string]diffMeta    `json:"servers"`
	Cases       []diffCaseReport       `json:"cases"`
	Infra       []string               `json:"infrastructure_failures,omitempty"`
	Summary     map[string]interface{} `json:"summary"`
}

// The same session initialization on both servers: utf8mb4 with MySQL
// 8.4's default collation, no TLS, the driver's default (no
// CLIENT_FOUND_ROWS: affected rows count changed rows).
const diffDSNParams = "collation=utf8mb4_0900_ai_ci&tls=false&allowNativePasswords=true&timeout=10s&readTimeout=30s&writeTimeout=30s"

func diffRandom(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func diffFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("INFRA: free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func diffRun(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...) // #nosec G204 -- fixed tool names, generated arguments
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	return out.String(), err
}

// startDiffMySQL runs a uniquely named container and waits for the final
// server: the image's entrypoint first runs a temporary server without
// networking ("port: 0") to initialize the data directory, so readiness is
// the "ready for connections" line with "port: 3306" followed by a ping.
func startDiffMySQL(t *testing.T, image string) (*diffSide, string) {
	t.Helper()
	ctx := context.Background()
	if out, err := diffRun(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image); err != nil {
		t.Fatalf("INFRA: image %s not available locally (pull it first): %v\n%s", image, err, out)
	}
	imageID, _ := diffRun(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image)
	name := "cobaltdb-mysqldiff-" + diffRandom(6)
	pass := "P" + diffRandom(12)
	args := []string{"run", "-d", "--pull=never", "--name", name,
		"--label", "cobaltdb.mysqldiff=1",
		"--memory", "1536m", "--memory-swap", "1536m", "--cpus", "2",
		"-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD=" + pass, "-e", "TZ=UTC",
		image}
	if out, err := diffRun(ctx, "docker", args...); err != nil {
		t.Fatalf("INFRA: docker run: %v\n%s", err, out)
	}
	// The image declares /var/lib/mysql a volume, so the container gets an
	// anonymous volume of its own; record it to prove it is removed too.
	mounts, _ := diffRun(ctx, "docker", "inspect", "--format",
		`{{range .Mounts}}{{if eq .Type "volume"}}{{.Name}} {{end}}{{end}}`, name)
	volumes := strings.Fields(mounts)
	t.Logf("mysql container %s volumes %v", name, volumes)
	t.Cleanup(func() {
		if os.Getenv("MYSQLDIFF_KEEP") != "" {
			t.Logf("keeping container %s and its volumes %v", name, volumes)
			return
		}
		// --volumes removes the container's anonymous volumes with it.
		out, err := diffRun(context.Background(), "docker", "rm", "-f", "--volumes", name)
		if err != nil {
			t.Errorf("INFRA: removing container %s: %v\n%s", name, err, out)
			return
		}
		for _, v := range volumes {
			if _, err := diffRun(context.Background(), "docker", "volume", "inspect", v); err == nil {
				t.Errorf("INFRA: volume %s of container %s survived its removal", v, name)
			}
		}
	})
	t.Logf("mysql container %s image %s (%s)", name, image, strings.TrimSpace(imageID))

	ready := regexp.MustCompile(`ready for connections.*port: 3306`)
	deadline := time.Now().Add(240 * time.Second)
	for {
		logs, _ := diffRun(ctx, "docker", "logs", name)
		if ready.MatchString(logs) {
			break
		}
		state, _ := diffRun(ctx, "docker", "inspect", "--format", "{{.State.Status}}", name)
		if strings.TrimSpace(state) != "running" {
			t.Fatalf("INFRA: container %s is %s:\n%s", name, strings.TrimSpace(state), logs)
		}
		if time.Now().After(deadline) {
			t.Fatalf("INFRA: MySQL not ready after 240s:\n%s", logs)
		}
		time.Sleep(time.Second)
	}
	portOut, err := diffRun(ctx, "docker", "port", name, "3306/tcp")
	if err != nil {
		t.Fatalf("INFRA: docker port: %v\n%s", err, portOut)
	}
	hostPort := strings.TrimSpace(strings.Split(strings.TrimSpace(portOut), "\n")[0])
	side := &diffSide{name: "mysql", dsn: fmt.Sprintf("root:%s@tcp(%s)/", pass, hostPort)}
	side.db = diffOpenAndPing(t, side.dsn)
	return side, strings.TrimSpace(imageID)
}

// startDiffCobaltDB builds cmd/cobaltdb-server from this tree and runs it
// on loopback ports with a fresh data directory and default SQL settings.
func startDiffCobaltDB(t *testing.T) *diffSide {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "cobaltdb-server")
	buildCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if out, err := diffRun(buildCtx, "go", "build", "-o", bin, "../cmd/cobaltdb-server"); err != nil {
		t.Fatalf("INFRA: building cobaltdb-server: %v\n%s", err, out)
	}
	pass := "P" + diffRandom(12)
	mysqlPort := diffFreePort(t)
	args := []string{
		"-data", filepath.Join(dir, "data"),
		"-mysql-addr", fmt.Sprintf("127.0.0.1:%d", mysqlPort),
		"-addr", fmt.Sprintf("127.0.0.1:%d", diffFreePort(t)),
		"-health-addr", fmt.Sprintf("127.0.0.1:%d", diffFreePort(t)),
		"-admin-user", "root", "-admin-pass", pass,
		"-mysql-auto-tls=false", "-memory-limit", "1G",
	}
	logPath := filepath.Join(dir, "server.log")
	logFile, err := os.Create(logPath) // #nosec G304 -- test temp dir
	if err != nil {
		t.Fatalf("INFRA: %v", err)
	}
	cmd := exec.Command(bin, args...) // #nosec G204 -- binary built above
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("INFRA: starting cobaltdb-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
		if t.Failed() {
			if b, err := os.ReadFile(logPath); err == nil { // #nosec G304 -- test temp dir
				tail := string(b)
				if len(tail) > 4000 {
					tail = tail[len(tail)-4000:]
				}
				t.Logf("cobaltdb-server log tail:\n%s", tail)
			}
		}
	})
	side := &diffSide{name: "cobaltdb", dsn: fmt.Sprintf("root:%s@tcp(127.0.0.1:%d)/", pass, mysqlPort)}
	side.db = diffOpenAndPing(t, side.dsn)
	return side
}

func diffOpenAndPing(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn+"?"+diffDSNParams)
	if err != nil {
		t.Fatalf("INFRA: open: %v", err)
	}
	// No idle connections: a case's connections are really closed when it
	// ends, so session state (sql_mode, USE, open transactions) never
	// reaches the next case.
	db.SetMaxIdleConns(0)
	t.Cleanup(func() { _ = db.Close() })
	deadline := time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = db.PingContext(ctx)
		cancel()
		if err == nil {
			return db
		}
		if time.Now().After(deadline) {
			t.Fatalf("INFRA: ping: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// diffMetadata records the environment each server reports. Every value is
// read with its own query, so an unknown one is recorded as an error rather
// than hiding the others.
func diffMetadata(ctx context.Context, db *sql.DB) diffMeta {
	m := diffMeta{Values: map[string]*string{}, Errors: map[string]string{}, ErrorCodes: map[string]*DiffError{}}
	// Read with the cases' database selected: without one, MySQL 8.0
	// answers an unknown function with 1046 (no database selected) rather
	// than 1305 (no such function).
	conn, err := db.Conn(ctx)
	if err != nil {
		m.Errors["connection"] = err.Error()
		return m
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE "+diffDatabase); err != nil {
		m.Errors["USE "+diffDatabase] = err.Error()
		return m
	}
	for _, expr := range []string{
		"VERSION()", "VERSION_WITH_UPDATE()", "@@version_comment", "@@sql_mode",
		"@@character_set_server", "@@collation_server", "@@character_set_database",
		"@@collation_database", "@@character_set_client", "@@character_set_connection",
		"@@collation_connection", "@@character_set_results", "@@time_zone",
		"@@system_time_zone", "@@transaction_isolation", "@@autocommit",
		"@@default_storage_engine", "@@lower_case_table_names",
	} {
		var v sql.NullString
		if err := conn.QueryRowContext(ctx, "SELECT "+expr).Scan(&v); err != nil {
			m.Errors[expr] = err.Error()
			var me *mysql.MySQLError
			if errors.As(err, &me) {
				m.ErrorCodes[expr] = &DiffError{Code: me.Number, SQLState: string(me.SQLState[:]), Message: me.Message}
			}
			continue
		}
		if v.Valid {
			s := v.String
			m.Values[expr] = &s
		} else {
			m.Values[expr] = nil
		}
	}
	return m
}

// observeDiffStep runs one statement on conn and reads its rows or affected
// rows, then SHOW WARNINGS on the same connection (diagnostic statements do
// not clear the diagnostics area: MySQL 8.4 manual, SHOW WARNINGS).
func observeDiffStep(ctx context.Context, conn *sql.Conn, s DiffStep) *DiffObservation {
	o := &DiffObservation{Kind: s.StepKind()}
	start := time.Now()
	defer func() { o.ElapsedMS = time.Since(start).Milliseconds() }()
	record := func(err error) bool {
		if err == nil {
			return false
		}
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			o.Error = &DiffError{Code: me.Number, SQLState: string(me.SQLState[:]), Message: me.Message}
			return true
		}
		o.Infra = err.Error()
		return true
	}
	if o.Kind == "exec" {
		res, err := conn.ExecContext(ctx, s.SQL)
		if record(err) {
			if o.Infra != "" {
				return o
			}
		} else {
			n, err := res.RowsAffected()
			if err != nil {
				o.Infra = "rows affected: " + err.Error()
				return o
			}
			o.Affected = &n
		}
	} else {
		rows, err := conn.QueryContext(ctx, s.SQL)
		if record(err) {
			if o.Infra != "" {
				return o
			}
		} else {
			if !readDiffRows(rows, o) {
				return o
			}
		}
	}
	wrows, err := conn.QueryContext(ctx, "SHOW WARNINGS")
	if err != nil {
		o.WarningsErr = err.Error()
		return o
	}
	defer wrows.Close()
	for wrows.Next() {
		var w DiffWarning
		if err := wrows.Scan(&w.Level, &w.Code, &w.Message); err != nil {
			o.WarningsErr = err.Error()
			return o
		}
		o.Warnings = append(o.Warnings, w)
	}
	if err := wrows.Err(); err != nil {
		o.WarningsErr = err.Error()
	}
	return o
}

// readDiffRows reads every row as raw bytes, keeping NULL apart from text.
// A failure in the middle of a result is a server error or infrastructure,
// never a short success.
func readDiffRows(rows *sql.Rows, o *DiffObservation) bool {
	defer rows.Close()
	cols, err := rows.ColumnTypes()
	if err != nil {
		o.Infra = "column types: " + err.Error()
		return false
	}
	for _, c := range cols {
		o.Columns = append(o.Columns, c.Name())
		o.Types = append(o.Types, c.DatabaseTypeName())
	}
	raw := make([]sql.RawBytes, len(cols))
	dest := make([]interface{}, len(cols))
	for i := range raw {
		dest[i] = &raw[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			o.Infra = "scan: " + err.Error()
			return false
		}
		row := make([]*string, len(cols))
		for i, b := range raw {
			if b != nil {
				s := string(b)
				row[i] = &s
			}
		}
		o.Rows = append(o.Rows, row)
	}
	if err := rows.Err(); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) {
			o.Error = &DiffError{Code: me.Number, SQLState: string(me.SQLState[:]), Message: me.Message}
			o.Rows, o.Columns, o.Types = nil, nil, nil
			return true
		}
		o.Infra = "rows: " + err.Error()
		return false
	}
	return true
}

// runDiffCase runs a case on fresh connections of one server. Steps run
// one at a time: a step is handed to its connection's goroutine and the
// next one starts only after it finishes (the barrier), or the case stops
// at its timeout and the rest of its steps stay unobserved.
func runDiffCase(t *testing.T, side *diffSide, c DiffCase) []*DiffObservation {
	t.Helper()
	ctx := context.Background()
	type job struct {
		step DiffStep
		done chan *DiffObservation
	}
	conns := map[string]*sql.Conn{}
	queues := map[string]chan job{}
	defer func() {
		for _, q := range queues {
			close(q)
		}
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	open := func(name string) (chan job, error) {
		if q, ok := queues[name]; ok {
			return q, nil
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		conn, err := side.db.Conn(cctx)
		if err != nil {
			return nil, err
		}
		if _, err := conn.ExecContext(cctx, "USE "+diffDatabase); err != nil {
			_ = conn.Close()
			return nil, err
		}
		q := make(chan job)
		go func() {
			for j := range q {
				timeout := diffStepTimeout
				if j.step.TimeoutMS > 0 {
					timeout = time.Duration(j.step.TimeoutMS) * time.Millisecond
				}
				sctx, cancel := context.WithTimeout(ctx, timeout)
				j.done <- observeDiffStep(sctx, conn, j.step)
				cancel()
			}
		}()
		conns[name] = conn
		queues[name] = q
		return q, nil
	}
	var out []*DiffObservation
	for _, s := range c.Steps {
		q, err := open(s.ConnName())
		if err != nil {
			out = append(out, &DiffObservation{Kind: s.StepKind(), Infra: "connection " + s.ConnName() + ": " + err.Error()})
			return out
		}
		timeout := diffStepTimeout
		if s.TimeoutMS > 0 {
			timeout = time.Duration(s.TimeoutMS) * time.Millisecond
		}
		done := make(chan *DiffObservation, 1)
		q <- job{step: s, done: done}
		select {
		case o := <-done:
			out = append(out, o)
			if o.Infra != "" {
				return out
			}
		case <-time.After(timeout + 5*time.Second):
			out = append(out, &DiffObservation{Kind: s.StepKind(), Infra: fmt.Sprintf("step did not finish within %s", timeout+5*time.Second)})
			return out
		}
	}
	return out
}

func TestMySQLDifferential(t *testing.T) {
	ref, err := DiffReferenceByName(os.Getenv("MYSQLDIFF_REFERENCE"))
	if err != nil {
		t.Fatalf("FIXTURE: %v", err)
	}
	image := os.Getenv("MYSQLDIFF_IMAGE")
	if image == "" {
		image = ref.Image
	}
	fixturePath := os.Getenv("MYSQLDIFF_FIXTURE")
	if fixturePath == "" {
		fixturePath = defaultDiffFixture
	}
	fixture, err := LoadDiffFixture(fixturePath)
	if err != nil {
		t.Fatalf("FIXTURE: %v", err)
	}
	if err := ValidateDiffFixture(fixture); err != nil {
		t.Fatalf("FIXTURE: %v", err)
	}

	report := diffReport{
		Reference: ref.Name,
		Started:   time.Now().UTC().Format(time.RFC3339),
		Image:     image,
		Fixture:   fixturePath,
		GoVersion: runtime.Version(),
		DSNParams: diffDSNParams,
		Meta:      map[string]diffMeta{},
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/go-sql-driver/mysql" {
				report.Driver = d.Path + " " + d.Version
			}
		}
	}
	if rev, err := diffRun(context.Background(), "git", "rev-parse", "HEAD"); err == nil {
		dirty, _ := diffRun(context.Background(), "git", "status", "--porcelain")
		report.CobaltDBRev = strings.TrimSpace(rev)
		if strings.TrimSpace(dirty) != "" {
			report.CobaltDBRev += " (working tree has local changes)"
		}
	}

	my, imageID := startDiffMySQL(t, image)
	report.ImageID = imageID
	cob := startDiffCobaltDB(t)
	ctx := context.Background()
	for _, side := range []*diffSide{my, cob} {
		if _, err := side.db.ExecContext(ctx, "CREATE DATABASE "+diffDatabase); err != nil {
			t.Fatalf("INFRA: %s: CREATE DATABASE %s: %v", side.name, diffDatabase, err)
		}
		report.Meta[side.name] = diffMetadata(ctx, side.db)
	}
	// The server must be the reference's release, reporting the update
	// component where the release has it (8.4.13+: VERSION_WITH_UPDATE())
	// and refusing the function (1305) where it does not (8.0).
	myMeta := report.Meta["mysql"]
	exact, err := ref.CheckIdentity(myMeta.Values["VERSION()"], myMeta.Values["VERSION_WITH_UPDATE()"],
		myMeta.ErrorCodes["VERSION_WITH_UPDATE()"])
	if err != nil {
		t.Fatalf("INFRA: MySQL %s reference: %v", ref.Name, err)
	}
	report.Version = exact
	t.Logf("REFERENCE MySQL %s: server reports %s (image %s)", ref.Name, exact, image)
	if v := report.Meta["cobaltdb"].Values["VERSION()"]; v == nil || !strings.Contains(*v, "CobaltDB") {
		t.Fatalf("INFRA: CobaltDB VERSION() is %s", diffMetaText(v))
	}
	for _, side := range []string{"mysql", "cobaltdb"} {
		meta, _ := json.Marshal(report.Meta[side])
		t.Logf("SERVER %s %s", side, meta)
	}

	var failed []string
	known, passed := 0, 0
	for _, source := range fixture.Cases {
		c := ResolveDiffCase(source, ref.Name)
		myObs := runDiffCase(t, my, c)
		cobObs := runDiffCase(t, cob, c)
		findings := EvaluateDiffCase(c, myObs, cobObs)
		cr := diffCaseReport{ID: c.ID, Task: c.Task, Known: c.KnownDifference(), Pass: len(findings) == 0,
			Findings: findings, Steps: c.Steps, MySQL: myObs, CobaltDB: cobObs}
		report.Cases = append(report.Cases, cr)
		if c.KnownDifference() {
			known++
		}
		if cr.Pass {
			passed++
			label := "same on both servers"
			if cr.Known {
				label = "known difference observed as pinned"
			}
			t.Logf("CASE [MySQL %s] %s (%s) PASS: %s", ref.Name, c.ID, c.Task, label)
			for i, s := range c.Steps {
				if s.MySQL != nil {
					t.Logf("  step %d %s\n    mysql:    %s\n    cobaltdb: %s", i+1, s.SQL, diffBrief(myObs[i]), diffBrief(cobObs[i]))
				}
			}
			continue
		}
		failed = append(failed, c.ID)
		t.Errorf("CASE [MySQL %s] %s (%s) FAIL", ref.Name, c.ID, c.Task)
		for _, f := range findings {
			t.Errorf("  %s", f)
		}
		for i, s := range c.Steps {
			t.Logf("  step %d [%s] %s\n    mysql:    %s\n    cobaltdb: %s", i+1, s.ConnName(), s.SQL,
				diffBrief(diffAt(myObs, i)), diffBrief(diffAt(cobObs, i)))
		}
	}
	report.Summary = map[string]interface{}{
		"reference": ref.Name, "mysql_exact_version": exact, "cases": len(fixture.Cases), "passed": passed, "known_differences": known, "failed_cases": failed,
	}
	if path := os.Getenv("MYSQLDIFF_REPORT"); path != "" {
		data, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Errorf("INFRA: writing report: %v", err)
		} else {
			t.Logf("report written to %s", path)
		}
	}
	t.Logf("SUMMARY reference=%s mysql=%s cases=%d passed=%d known_differences=%d failed=%v", ref.Name, exact, len(fixture.Cases), passed, known, failed)
}

func diffMetaText(v *string) string {
	if v == nil {
		return "NULL or unrecorded"
	}
	return strconv.Quote(*v)
}

func diffAt(obs []*DiffObservation, i int) *DiffObservation {
	if i < len(obs) {
		return obs[i]
	}
	return nil
}

func diffBrief(o *DiffObservation) string {
	if o == nil {
		return "(not observed)"
	}
	b, _ := json.Marshal(o)
	return string(b)
}
