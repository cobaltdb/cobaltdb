package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Statement digest statistics: performance_schema's
// events_statements_summary_by_digest, events_statements_histogram_by_digest
// and events_statements_histogram_global, for the statements clients run
// (DB.Exec and DB.Query; the statements of stored programs and those the
// protocol answers itself are not counted). Digests are MySQL's
// (query.StatementDigest). Timers are picoseconds, as MySQL's. Lock time,
// rows examined, CPU time and the plan counters (SUM_SELECT_SCAN, ...)
// are not instrumented and read 0.

// digestTableSize is performance_schema_digests_size: digests past it
// are counted in one row whose SCHEMA_NAME and DIGEST are NULL.
var digestTableSize = 10000

const (
	// digestSampleAge is performance_schema_max_digest_sample_age: an
	// older sample is replaced by the next statement.
	digestSampleAge = 60 * time.Second
	// digestSampleTextMax is performance_schema_max_sql_text_length.
	digestSampleTextMax = 1024

	histogramBuckets = 450
)

// histogramTimers are performance_schema's bucket bounds in picoseconds
// (pfs_histogram.cc): 0, then 10 us growing 4.7% a bucket (a factor of 10
// every 50 buckets), the last unbounded.
var histogramTimers = func() [histogramBuckets + 1]uint64 {
	var t [histogramBuckets + 1]uint64
	cur := float64(10 * 1000 * 1000)
	for i := 1; i < histogramBuckets; i++ {
		t[i] = uint64(cur)
		cur *= 1.0471285480508996
	}
	t[histogramBuckets] = ^uint64(0)
	return t
}()

// histogramBucket is the bucket a wait falls in.
func histogramBucket(wait uint64) int {
	lo, hi := 0, histogramBuckets-1
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if histogramTimers[mid] <= wait {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

type digestHistogram [histogramBuckets]uint64

type digestKey struct {
	schema string
	digest string
}

// digestRow accumulates one digest's statements; mu guards it.
type digestRow struct {
	mu                               sync.Mutex
	schema, digest, text             string
	overflow                         bool
	count, sumWait, minWait, maxWait uint64
	errors, warnings, affected, sent uint64
	firstSeen, lastSeen              time.Time
	sample                           string
	sampleSeen                       time.Time
	sampleWait                       uint64
	hist                             digestHistogram
}

// statementDigests holds the digest table and the global histogram.
type statementDigests struct {
	mu       sync.RWMutex
	rows     map[digestKey]*digestRow
	order    []*digestRow // in first-seen order
	overflow *digestRow

	histMu sync.Mutex
	global digestHistogram

	// texts caches digests by statement text (clients repeat their
	// prepared statements' texts); replaced once it holds
	// digestCacheSize texts.
	texts  atomic.Pointer[sync.Map]
	textsN atomic.Int64

	off atomic.Bool
}

const (
	digestCacheSize    = 4096
	digestCacheTextMax = 1024
)

type digestTextKey struct {
	sql                     string
	ansiQuotes, noBackslash bool
}

type digestOf struct{ hash, text string }

func newStatementDigests() *statementDigests {
	d := &statementDigests{rows: make(map[digestKey]*digestRow)}
	d.texts.Store(new(sync.Map))
	return d
}

// digest is query.StatementDigest through the text cache.
func (d *statementDigests) digest(st digestStatement) (string, string) {
	if len(st.sql) > digestCacheTextMax {
		return query.StatementDigest(st.sql, st.ansiQuotes, st.noBackslash)
	}
	key := digestTextKey{st.sql, st.ansiQuotes, st.noBackslash}
	texts := d.texts.Load()
	if v, ok := texts.Load(key); ok {
		of := v.(digestOf)
		return of.hash, of.text
	}
	hash, text := query.StatementDigest(st.sql, st.ansiQuotes, st.noBackslash)
	if d.textsN.Add(1) > digestCacheSize {
		d.textsN.Store(0)
		texts = new(sync.Map)
		d.texts.Store(texts)
	}
	texts.Store(key, digestOf{hash, text})
	return hash, text
}

// digestStatement is what a statement leaves in the digest tables.
type digestStatement struct {
	sql            string
	schema         string
	ansiQuotes     bool
	noBackslash    bool
	start, end     time.Time
	failed         bool
	warnings       uint64
	affected, sent uint64
}

// record adds a finished statement.
func (d *statementDigests) record(st digestStatement) {
	if d == nil || d.off.Load() {
		return
	}
	wait := uint64(st.end.Sub(st.start)) * 1000 // picoseconds
	d.histMu.Lock()
	d.global[histogramBucket(wait)]++
	d.histMu.Unlock()

	hash, text := d.digest(st)
	key := digestKey{st.schema, hash}
	d.mu.RLock()
	row := d.rows[key]
	d.mu.RUnlock()
	if row == nil {
		d.mu.Lock()
		if row = d.rows[key]; row == nil {
			if len(d.rows) >= digestTableSize {
				if d.overflow == nil {
					d.overflow = &digestRow{overflow: true}
				}
				row = d.overflow
			} else {
				row = &digestRow{schema: st.schema, digest: hash, text: text}
				d.rows[key] = row
				d.order = append(d.order, row)
			}
		}
		d.mu.Unlock()
	}
	row.add(st, wait)
}

func (r *digestRow) add(st digestStatement, wait uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 || wait < r.minWait {
		r.minWait = wait
	}
	if wait > r.maxWait {
		r.maxWait = wait
	}
	if r.count == 0 {
		r.firstSeen = st.start
	}
	r.count++
	r.sumWait += wait
	r.lastSeen = st.start
	if st.failed {
		r.errors++
	}
	r.warnings += st.warnings
	r.affected += st.affected
	r.sent += st.sent
	r.hist[histogramBucket(wait)]++
	if r.overflow {
		return
	}
	if r.sample == "" || wait > r.sampleWait || st.start.Sub(r.sampleSeen) > digestSampleAge {
		text := st.sql
		if len(text) > digestSampleTextMax {
			text = text[:digestSampleTextMax]
		}
		r.sample, r.sampleSeen, r.sampleWait = text, st.start, wait
	}
}

// reset empties the digest table (TRUNCATE TABLE of the summary).
func (d *statementDigests) reset() {
	d.mu.Lock()
	d.rows = make(map[digestKey]*digestRow)
	d.order = nil
	d.overflow = nil
	d.mu.Unlock()
}

// resetHistograms empties every digest's histogram (TRUNCATE TABLE
// events_statements_histogram_by_digest).
func (d *statementDigests) resetHistograms() {
	for _, r := range d.snapshot() {
		r.mu.Lock()
		r.hist = digestHistogram{}
		r.mu.Unlock()
	}
}

// resetGlobal empties the global histogram.
func (d *statementDigests) resetGlobal() {
	d.histMu.Lock()
	d.global = digestHistogram{}
	d.histMu.Unlock()
}

func (d *statementDigests) snapshot() []*digestRow {
	d.mu.RLock()
	defer d.mu.RUnlock()
	rows := append([]*digestRow(nil), d.order...)
	if d.overflow != nil {
		rows = append(rows, d.overflow)
	}
	return rows
}

// quantiles are the upper bounds of the buckets holding the 95th, 99th
// and 99.9th percentiles.
func (h *digestHistogram) quantiles() (q95, q99, q999 uint64) {
	var total uint64
	for _, n := range h {
		total += n
	}
	if total == 0 {
		return 0, 0, 0
	}
	c95, c99, c999 := (total*95+99)/100, (total*99+99)/100, (total*999+999)/1000
	var cum uint64
	for i, n := range h {
		cum += n
		if q95 == 0 && cum >= c95 {
			q95 = histogramTimers[i+1]
		}
		if q99 == 0 && cum >= c99 {
			q99 = histogramTimers[i+1]
		}
		if cum >= c999 {
			return q95, q99, histogramTimers[i+1]
		}
	}
	return q95, q99, q999
}

func nullable(s string, null bool) interface{} {
	if null {
		return nil
	}
	return s
}

// summaryRows are events_statements_summary_by_digest's rows.
func (d *statementDigests) summaryRows() [][]interface{} {
	var out [][]interface{}
	for _, r := range d.snapshot() {
		r.mu.Lock()
		if r.count == 0 {
			r.mu.Unlock()
			continue
		}
		q95, q99, q999 := r.hist.quantiles()
		zero := uint64(0)
		row := []interface{}{
			nullable(r.schema, r.overflow || r.schema == ""), nullable(r.digest, r.overflow), nullable(r.text, r.overflow),
			r.count, r.sumWait, r.minWait, r.sumWait / r.count, r.maxWait,
			zero, r.errors, r.warnings, r.affected, r.sent, zero,
			zero, zero, zero, zero, zero, zero, zero, zero, zero, zero, zero, zero, zero,
			zero, zero, zero, zero,
			digestTime(r.firstSeen), digestTime(r.lastSeen),
			q95, q99, q999,
			nullable(r.sample, r.overflow), sampleTime(r), r.sampleWait,
		}
		r.mu.Unlock()
		out = append(out, row)
	}
	return out
}

func sampleTime(r *digestRow) interface{} {
	if r.overflow {
		return "0000-00-00 00:00:00.000000"
	}
	return digestTime(r.sampleSeen)
}

// digestTime writes a TIMESTAMP(6) in the server's zone (UTC).
func digestTime(t time.Time) string {
	return t.UTC().Format("2006-01-02 15:04:05.000000")
}

// histogramRows are a histogram's 450 rows: bucket, low, high, count,
// cumulative count and its quantile.
func histogramRows(h *digestHistogram, prefix ...interface{}) [][]interface{} {
	var total uint64
	for _, n := range h {
		total += n
	}
	out := make([][]interface{}, 0, histogramBuckets)
	var cum uint64
	for i, n := range h {
		cum += n
		q := 0.0
		if total > 0 {
			q = float64(cum) / float64(total)
		}
		row := append(append([]interface{}(nil), prefix...),
			int64(i), histogramTimers[i], histogramTimers[i+1], n, cum, q)
		out = append(out, row)
	}
	return out
}

// histogramByDigestRows are events_statements_histogram_by_digest's rows.
func (d *statementDigests) histogramByDigestRows() [][]interface{} {
	var out [][]interface{}
	for _, r := range d.snapshot() {
		r.mu.Lock()
		h := r.hist
		schema, digest := nullable(r.schema, r.overflow || r.schema == ""), nullable(r.digest, r.overflow)
		r.mu.Unlock()
		out = append(out, histogramRows(&h, schema, digest)...)
	}
	return out
}

// histogramGlobalRows are events_statements_histogram_global's rows.
func (d *statementDigests) histogramGlobalRows() [][]interface{} {
	d.histMu.Lock()
	h := d.global
	d.histMu.Unlock()
	return histogramRows(&h)
}

// digestTableRows serves the catalog's performance_schema digest tables.
func (db *DB) digestTableRows(table string) [][]interface{} {
	switch table {
	case "events_statements_summary_by_digest":
		return db.digests.summaryRows()
	case "events_statements_histogram_by_digest":
		return db.digests.histogramByDigestRows()
	case "events_statements_histogram_global":
		return db.digests.histogramGlobalRows()
	}
	return nil
}

// recordDigest adds a client statement to the digest tables once it
// ended (a statement that is no query is counted by the Exec it falls
// back to).
func (db *DB) recordDigest(ctx context.Context, sql string, start time.Time, err error, affected, sent uint64) {
	if db.digests == nil || errors.Is(err, errNotAQuery) || errors.Is(err, ErrDatabaseClosed) {
		return
	}
	st := digestStatement{sql: sql, start: start, end: time.Now(), failed: err != nil, affected: affected, sent: sent}
	if sess := sessionFrom(ctx); sess != nil {
		st.schema = sess.Database()
		st.ansiQuotes = !sess.doubleQuotesAreStrings()
		st.noBackslash = sess.NoBackslashEscapes()
		st.warnings = uint64(sess.WarningCount())
	}
	db.digests.record(st)
}

// truncatePerformanceSchema runs TRUNCATE TABLE of a performance_schema
// table: the digest tables are reset, the other summary, history and
// connection tables (which hold no rows here) accept it, and the rest
// are 1142, as in MySQL; an information_schema table is 1044.
func (db *DB) truncatePerformanceSchema(ctx context.Context, table string) error {
	switch table {
	case "events_statements_summary_by_digest":
		db.digests.reset()
		return nil
	case "events_statements_histogram_by_digest":
		db.digests.resetHistograms()
		return nil
	case "events_statements_histogram_global":
		db.digests.resetGlobal()
		return nil
	}
	user := "root@localhost"
	if sess := sessionFrom(ctx); sess != nil {
		if u, ok := sess.SystemVariable("session_user"); ok {
			if name, _ := u.(string); name != "" {
				user = name
			}
		}
	}
	quoted := user
	if at := strings.LastIndexByte(user, '@'); at >= 0 {
		quoted = "'" + user[:at] + "'@'" + user[at+1:] + "'"
	}
	if _, ok := query.PerformanceSchemaTables[table]; !ok && !performanceSchemaServed[table] {
		return &CodedError{Code: 1044, Msg: fmt.Sprintf("Access denied for user %s to database 'information_schema'", quoted)}
	}
	if performanceSchemaTruncatable(table) {
		return nil
	}
	return &CodedError{Code: 1142, Msg: fmt.Sprintf("DROP command denied to user %s for table '%s'", quoted, table)}
}

// performanceSchemaServed are the performance_schema tables served with
// rows under information_schema (stripSchemaQualifiers).
var performanceSchemaServed = map[string]bool{
	"session_variables": true, "global_variables": true, "session_status": true, "global_status": true,
	"threads": true, "processlist": true, "events_statements_summary_global_by_event_name": true,
	"setup_consumers": true, "session_connect_attrs": true, "session_account_connect_attrs": true,
}

// performanceSchemaTruncatable tells the tables MySQL's TRUNCATE TABLE
// resets: summaries, histograms, event histories and current events, and
// the accounts/hosts/users connection tables.
func performanceSchemaTruncatable(table string) bool {
	switch table {
	case "accounts", "hosts", "users":
		return true
	}
	for _, part := range []string{"summary", "histogram", "_history", "_current"} {
		if strings.Contains(table, part) {
			return true
		}
	}
	return false
}
