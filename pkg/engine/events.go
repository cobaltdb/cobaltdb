package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

// The event scheduler (CREATE EVENT). Events are stored in the catalog
// with their times resolved to UTC when created; a goroutine started with
// the job scheduler checks them every second and runs each due body like
// a procedure body (routine_exec.go) in a session of the creator's time
// zone. A one-time event (AT) runs once and is then dropped, or disabled
// with ON COMPLETION PRESERVE; a recurring one (EVERY) runs at STARTS plus
// whole intervals until ENDS. A run's time is kept in memory and in the
// catalog (persisted at the next checkpoint), so after a crash an interval
// may run once more.

const eventTimeLayout = "2006-01-02 15:04:05"

type eventScheduler struct {
	stop chan struct{}
	done chan struct{}
	once sync.Once
}

// startEventScheduler starts the loop that runs due events.
func (db *DB) startEventScheduler() {
	es := &eventScheduler{stop: make(chan struct{}), done: make(chan struct{})}
	db.events = es
	go func() {
		defer close(es.done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-es.stop:
				return
			case <-ticker.C:
				if db.closed.Load() {
					return
				}
				db.runDueEvents(time.Now().UTC())
			}
		}
	}()
}

// stopEventScheduler stops the loop and waits for a running event.
func (db *DB) stopEventScheduler() {
	es := db.events
	if es == nil {
		return
	}
	es.once.Do(func() { close(es.stop) })
	<-es.done
}

// runDueEvents runs every enabled event due at now.
func (db *DB) runDueEvents(now time.Time) {
	// A replica first: it gets the master's event writes, as MySQL's
	// SLAVESIDE_DISABLED events, and a snapshot it applies replaces
	// db.catalog under db.mu, which this goroutine does not hold.
	if mgr := db.replicationMgr; mgr != nil && mgr.Role() == replication.RoleSlave {
		return
	}
	if !db.catalog.HasEvents() {
		return
	}
	for _, ev := range db.catalog.Events() {
		if ev.Disabled {
			continue
		}
		due, finished := eventDue(ev, now)
		if due {
			// An ALTER EVENT ... DISABLE or a DROP since Events() was read
			// (while an earlier event ran) stops this run.
			if cur, ok := db.catalog.Event(ev.Name); !ok || cur.Disabled {
				continue
			}
			db.runEvent(ev)
			ev.LastExecuted = now.Format(eventTimeLayout)
		}
		if due && ev.At != "" {
			finished = true
		}
		if finished {
			if ev.Preserve {
				ev.Disabled = true
			} else {
				ctx := WithSession(context.Background(), NewSession())
				if _, err := db.Exec(ctx, "DROP EVENT IF EXISTS "+quoteMySQLIdent(ev.Name)); err != nil {
					db.options.CoreStorage.Logger.Warnf("event %s: drop after completion: %v", ev.Name, err)
				}
				continue
			}
		}
		if due || finished {
			lastExecuted := ""
			if due {
				lastExecuted = ev.LastExecuted
			}
			if err := db.catalog.RecordEventRun(ev.Name, lastExecuted, finished && ev.Preserve); err != nil {
				db.options.CoreStorage.Logger.Warnf("event %s: %v", ev.Name, err)
			}
		}
	}
}

// eventDue reports whether ev is due at now, and whether it has no runs
// left.
func eventDue(ev catalog.EventDef, now time.Time) (due, finished bool) {
	last, ranBefore := parseEventTime(ev.LastExecuted)
	if ev.At != "" {
		at, ok := parseEventTime(ev.At)
		return ok && !ranBefore && !now.Before(at), ranBefore
	}
	starts, ok := parseEventTime(ev.Starts)
	if !ok {
		starts, ok = parseEventTime(ev.Created)
		if !ok {
			return false, false
		}
	}
	ends, hasEnd := parseEventTime(ev.Ends)
	if hasEnd && now.After(ends) {
		finished = true
	}
	if now.Before(starts) || ev.Every <= 0 {
		return false, finished
	}
	slot := latestEventSlot(starts, ev.Every, ev.Unit, now)
	if hasEnd && slot.After(ends) {
		return false, true
	}
	if ranBefore && !last.Before(slot) {
		return false, finished
	}
	return true, finished
}

// latestEventSlot is the last time at or before now that is STARTS plus a
// whole number of intervals.
func latestEventSlot(starts time.Time, n int64, unit string, now time.Time) time.Time {
	var step time.Duration
	switch unit {
	case "SECOND":
		step = time.Second
	case "MINUTE":
		step = time.Minute
	case "HOUR":
		step = time.Hour
	case "DAY":
		step = 24 * time.Hour
	case "WEEK":
		step = 7 * 24 * time.Hour
	}
	if step > 0 {
		d := step * time.Duration(n)
		k := now.Sub(starts) / d
		return starts.Add(k * d)
	}
	months := int(n)
	switch unit {
	case "QUARTER":
		months *= 3
	case "YEAR":
		months *= 12
	}
	slot := starts
	for i := 1; i < 100000; i++ {
		next := starts.AddDate(0, months*i, 0)
		if next.After(now) {
			break
		}
		slot = next
	}
	return slot
}

func parseEventTime(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.ParseInLocation(eventTimeLayout, s, time.UTC)
	return t, err == nil
}

// runEvent runs an event's body; errors are logged, as MySQL writes them
// to its error log.
func (db *DB) runEvent(ev catalog.EventDef) {
	defer func() {
		if r := recover(); r != nil {
			db.options.CoreStorage.Logger.Errorf("event %s: panic: %v", ev.Name, r)
		}
	}()
	sess := NewSession()
	if ev.TimeZone != "" {
		sess.assign("time_zone", ev.TimeZone, -1)
	}
	if ev.SQLMode != nil {
		sess.enterRoutineSQLMode(ev.SQLMode) // the body runs under its creation sql_mode, as MySQL's
	}
	ctx := WithSession(context.Background(), sess)
	parsed, err := query.Parse("CREATE PROCEDURE __event_body() " + ev.Body)
	if err != nil {
		db.options.CoreStorage.Logger.Warnf("event %s: %v", ev.Name, err)
		return
	}
	proc, ok := parsed.(*query.CreateProcedureStmt)
	if !ok {
		return
	}
	exec := &routineExec{db: db, ctx: ctx}
	exec.scopes = []*routineScope{{vars: map[string]*routineVar{}, cursors: map[string]*routineCursor{}}}
	db.mu.RLock()
	closed := db.closed.Load()
	db.mu.RUnlock()
	if closed {
		return
	}
	if db.replRowMode {
		// The body's writes replicate as rows, in commit order with the
		// sessions' writes.
		db.replOrderMu.Lock()
		db.replCaptureMu.RLock()
	}
	if err := exec.runBlock(proc.Body, ""); err != nil {
		db.options.CoreStorage.Logger.Warnf("event %s: %v", ev.Name, err)
	}
	if db.replRowMode {
		needWait, repErr := db.replicateCommittedRows()
		db.replCaptureMu.RUnlock()
		db.replOrderMu.Unlock()
		if repErr != nil {
			db.options.CoreStorage.Logger.Warnf("event %s: %v", ev.Name, repErr)
		} else if needWait {
			if mgr := db.replicationMasterManager(); mgr != nil {
				if err := db.replicationSyncWait(mgr); err != nil {
					db.options.CoreStorage.Logger.Warnf("event %s: %v", ev.Name, err)
				}
			}
		}
	}
	if exec.rows != nil {
		_ = exec.rows.Close()
	}
}

// eventTime evaluates a schedule time expression in the session's zone
// and returns it in UTC.
func (db *DB) eventTime(ctx context.Context, e query.Expression) (string, error) {
	if e == nil {
		return "", nil
	}
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: []query.Expression{e}}, nil)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	if len(rows.rows) == 0 || len(rows.rows[0]) == 0 || rows.rows[0][0] == nil {
		return "", fmt.Errorf("Incorrect AT value: NULL") //nolint:staticcheck // MySQL's 1542
	}
	text := strings.TrimSpace(catalog.ValueToStringKey(rows.rows[0][0]))
	loc := db.statementLocation(ctx)
	for _, layout := range []string{"2006-01-02 15:04:05.999999", eventTimeLayout, "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, text, loc); err == nil {
			return t.UTC().Format(eventTimeLayout), nil
		}
	}
	return "", fmt.Errorf("Incorrect AT value: '%s'", text) //nolint:staticcheck // MySQL's 1542
}

// eventSchedule resolves a schedule into def.
func (db *DB) eventSchedule(ctx context.Context, sched *query.EventSchedule, def *catalog.EventDef) error {
	def.At, def.Every, def.Unit, def.Starts, def.Ends = "", 0, "", "", ""
	if sched.At != nil {
		at, err := db.eventTime(ctx, sched.At)
		if err != nil {
			return err
		}
		def.At = at
		return nil
	}
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: []query.Expression{sched.Every}}, nil)
	if err != nil {
		return err
	}
	var n int64
	if len(rows.rows) == 1 && len(rows.rows[0]) == 1 {
		n, _ = strconv.ParseInt(catalog.ValueToStringKey(rows.rows[0][0]), 10, 64)
	}
	_ = rows.Close()
	if n <= 0 {
		return fmt.Errorf("INTERVAL is either not positive or too big") //nolint:staticcheck // MySQL's 1543
	}
	def.Every, def.Unit = n, sched.EveryUnit
	if def.Starts, err = db.eventTime(ctx, sched.Starts); err != nil {
		return err
	}
	if def.Ends, err = db.eventTime(ctx, sched.Ends); err != nil {
		return err
	}
	if def.Starts == "" {
		def.Starts = db.nowUTC()
	}
	if def.Ends != "" && def.Ends < def.Starts {
		return fmt.Errorf("ENDS is either invalid or before STARTS") //nolint:staticcheck // MySQL's 1521
	}
	return nil
}

func (db *DB) nowUTC() string {
	return time.Now().UTC().Format(eventTimeLayout)
}

func (db *DB) sessionTimeZoneName(ctx context.Context) string {
	if sess := sessionFrom(ctx); sess != nil {
		if name, ok := sess.timeZone(); ok {
			return name
		}
	}
	return "SYSTEM"
}

// executeCreateEvent runs CREATE EVENT.
func (db *DB) executeCreateEvent(ctx context.Context, s *query.CreateEventStmt) (Result, error) {
	now := db.nowUTC()
	def := catalog.EventDef{Name: s.Name, Preserve: s.Preserve, Disabled: s.Disabled, Comment: s.Comment,
		Body: s.BodyText, TimeZone: db.sessionTimeZoneName(ctx), Created: now, Altered: now}
	if err := db.eventSchedule(ctx, s.Schedule, &def); err != nil {
		return Result{}, err
	}
	db.eventSessionSettings(ctx, &def)
	if def.At != "" && def.At < now && !def.Preserve {
		// MySQL: created and dropped at once (a warning, 1588).
		if _, exists := db.catalog.Event(s.Name); exists && !s.IfNotExists {
			return Result{}, fmt.Errorf("Event '%s' already exists", s.Name) //nolint:staticcheck // MySQL's 1537
		}
		return Result{}, nil
	}
	return Result{}, db.catalog.CreateEvent(def, s.IfNotExists)
}

// executeAlterEvent runs ALTER EVENT.
func (db *DB) executeAlterEvent(ctx context.Context, s *query.AlterEventStmt) (Result, error) {
	def, ok := db.catalog.Event(s.Name)
	if !ok {
		return Result{}, fmt.Errorf("Unknown event '%s'", s.Name) //nolint:staticcheck // MySQL's 1539
	}
	if s.Schedule != nil {
		if err := db.eventSchedule(ctx, s.Schedule, &def); err != nil {
			return Result{}, err
		}
		def.LastExecuted = ""
		def.TimeZone = db.sessionTimeZoneName(ctx)
	}
	if s.Preserve != nil {
		def.Preserve = *s.Preserve
	}
	if s.Disabled != nil {
		def.Disabled = *s.Disabled
	}
	if s.Comment != nil {
		def.Comment = *s.Comment
	}
	if s.BodyText != "" {
		def.Body = s.BodyText
	}
	name := def.Name
	if s.NewName != "" {
		def.Name = s.NewName
	}
	def.Altered = db.nowUTC()
	keep := def.SQLMode
	db.eventSessionSettings(ctx, &def)
	def.SQLMode = keep // MySQL's ALTER EVENT records the session's character sets, not its sql_mode
	return Result{}, db.catalog.UpdateEvent(name, def)
}

// eventSessionSettings records the session's sql_mode,
// character_set_client and collation_connection on def.
func (db *DB) eventSessionSettings(ctx context.Context, def *catalog.EventDef) {
	sess := sessionFrom(ctx)
	if sess == nil {
		return
	}
	mode := sess.effectiveSQLMode()
	def.SQLMode = &mode
	if v, ok := sess.variable("@@character_set_client"); ok && v != nil {
		def.CharsetClient = fmt.Sprint(v)
	}
	if v, ok := sess.variable("@@collation_connection"); ok && v != nil {
		def.CollationConnection = fmt.Sprint(v)
	}
}

// showCreateEvent answers SHOW CREATE EVENT.
func (db *DB) showCreateEvent(name string) (*Rows, error) {
	ev, ok := db.catalog.Event(name)
	if !ok {
		return nil, fmt.Errorf("Unknown event '%s'", name) //nolint:staticcheck // MySQL's 1539
	}
	client, connection := db.catalog.EventCharsets(ev)
	return &Rows{
		columns: []string{"Event", "sql_mode", "time_zone", "Create Event", "character_set_client",
			"collation_connection", "Database Collation"},
		rows: [][]interface{}{{ev.Name, catalog.EventSQLMode(ev), ev.TimeZone, eventCreateSQL(ev),
			client, connection, db.catalog.DatabaseCollation()}},
	}, nil
}

// eventCreateSQL writes an event's definition as MySQL's SHOW CREATE
// EVENT does (times in UTC).
func eventCreateSQL(ev catalog.EventDef) string {
	var b strings.Builder
	b.WriteString("CREATE DEFINER=`root`@`localhost` EVENT " + quoteMySQLIdent(ev.Name) + " ON SCHEDULE ")
	if ev.At != "" {
		b.WriteString("AT '" + ev.At + "'")
	} else {
		fmt.Fprintf(&b, "EVERY %d %s", ev.Every, ev.Unit)
		if ev.Starts != "" {
			b.WriteString(" STARTS '" + ev.Starts + "'")
		}
		if ev.Ends != "" {
			b.WriteString(" ENDS '" + ev.Ends + "'")
		}
	}
	if ev.Preserve {
		b.WriteString(" ON COMPLETION PRESERVE")
	} else {
		b.WriteString(" ON COMPLETION NOT PRESERVE")
	}
	if ev.Disabled {
		b.WriteString(" DISABLE")
	} else {
		b.WriteString(" ENABLE")
	}
	if ev.Comment != "" {
		b.WriteString(" COMMENT '" + strings.ReplaceAll(ev.Comment, "'", "''") + "'")
	}
	b.WriteString(" DO " + ev.Body)
	return b.String()
}
