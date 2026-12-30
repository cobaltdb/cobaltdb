package catalog

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func (c *Catalog) CreateMaterializedView(name string, selectStmt *query.SelectStmt, ifNotExists bool) error {
	return c.CreateMaterializedViewSQL(name, selectStmt, ifNotExists, "")
}

func (c *Catalog) CreateMaterializedViewSQL(name string, selectStmt *query.SelectStmt, ifNotExists bool, sql string) error {
	c.mu.Lock()
	if _, exists := c.materializedViews[name]; exists {
		c.mu.Unlock()
		if ifNotExists {
			return nil // Silently succeed
		}
		return fmt.Errorf("materialized view %s already exists", name)
	}

	c.mu.Unlock()
	// Execute the query to get initial data (outside lock since Select takes its own lock)
	columns, rows, err := c.Select(selectStmt, nil)
	if err != nil {
		return fmt.Errorf("failed to execute materialized view query: %w", err)
	}

	// Convert rows to map format
	data := make([]map[string]interface{}, len(rows))
	for i, row := range rows {
		rowMap := make(map[string]interface{})
		for j, col := range columns {
			if j < len(row) {
				rowMap[col] = row[j]
			}
		}
		data[i] = rowMap
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	if _, exists := c.materializedViews[name]; exists {
		if ifNotExists {
			return nil
		}
		return fmt.Errorf("materialized view %s already exists", name)
	}
	if c.materializedViewSQL == nil {
		c.materializedViewSQL = make(map[string]string)
	}
	if strings.TrimSpace(sql) == "" {
		sql = createMaterializedViewSQL(name, selectStmt)
	}
	c.materializedViews[name] = &MaterializedViewDef{
		Name:        name,
		Columns:     cloneStringSlice(columns),
		Query:       selectStmt,
		Data:        data,
		LastRefresh: time.Now(),
	}
	c.materializedViewSQL[name] = strings.TrimSpace(sql)
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:               undoCreateMaterializedView,
			materializedViewName: name,
			materializedViewSQL:  c.materializedViewSQL[name],
		})
	}

	return nil
}

// ListMaterializedViewSQL returns persisted CREATE MATERIALIZED VIEW statements keyed by view name.
func (c *Catalog) ListMaterializedViewSQL() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make(map[string]string, len(c.materializedViewSQL))
	for name, sql := range c.materializedViewSQL {
		out[name] = sql
	}
	return out
}

func (c *Catalog) DropMaterializedView(name string, ifExists bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	mv, exists := c.materializedViews[name]
	if !exists {
		if ifExists {
			return nil // Silently succeed
		}
		return fmt.Errorf("materialized view %s not found", name)
	}

	if err := c.deleteCatalogDef("mv:" + name); err != nil {
		return fmt.Errorf("failed to delete materialized view metadata %s: %w", name, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:               undoDropMaterializedView,
			materializedViewName: name,
			materializedViewDef:  cloneMaterializedViewDef(mv),
			materializedViewSQL:  c.materializedViewSQL[name],
		})
	}
	delete(c.materializedViews, name)
	delete(c.materializedViewSQL, name)
	// Clear cached query result so subsequent SELECTs fail as expected.
	if c.cteResults != nil {
		delete(c.cteResults, toLowerFast(name))
	}
	return nil
}

func (c *Catalog) RefreshMaterializedView(name string) error {
	c.mu.RLock()
	mv, exists := c.materializedViews[name]
	if !exists {
		c.mu.RUnlock()
		return fmt.Errorf("materialized view %s not found", name)
	}
	queryStmt := mv.Query
	c.mu.RUnlock()

	// Re-execute the query (outside lock since Select takes its own lock)
	columns, rows, err := c.Select(queryStmt, nil)
	if err != nil {
		return fmt.Errorf("failed to refresh materialized view: %w", err)
	}

	// Convert rows to map format
	data := make([]map[string]interface{}, len(rows))
	for i, row := range rows {
		rowMap := make(map[string]interface{})
		for j, col := range columns {
			if j < len(row) {
				rowMap[col] = row[j]
			}
		}
		data[i] = rowMap
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	mv.Data = data
	mv.Columns = cloneStringSlice(columns)
	mv.LastRefresh = time.Now()
	// Clear cached query result so subsequent SELECTs see fresh data.
	if c.cteResults != nil {
		delete(c.cteResults, toLowerFast(name))
	}

	return nil
}

func (c *Catalog) GetMaterializedView(name string) (*MaterializedViewDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	mv, err := c.getMaterializedViewLocked(name)
	if err != nil {
		return nil, err
	}
	return cloneMaterializedViewDef(mv), nil
}

// getMaterializedViewLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) getMaterializedViewLocked(name string) (*MaterializedViewDef, error) {
	mv, exists := c.materializedViews[name]
	if !exists {
		return nil, fmt.Errorf("materialized view %s not found", name)
	}
	return mv, nil
}

func (c *Catalog) ListMaterializedViews() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.materializedViews))
	for name := range c.materializedViews {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// viewUpdatableLocked reports whether writes through view name reach rows
// of one base table (the engine's updatable views): it reads one table or
// such a view, without joins, grouping, aggregates, DISTINCT or LIMIT.
func (c *Catalog) viewUpdatableLocked(name string, depth int) bool {
	v, ok := c.viewNamed(name)
	if !ok || v == nil || depth > 32 || c.viewTemptableLocked(name) {
		return false
	}
	return c.queryUpdatableLocked(v, depth, false)
}

// QueryUpdatable reports whether a view of q would be updatable, as
// CREATE VIEW ... WITH CHECK OPTION needs (MySQL's 1368 otherwise).
func (c *Catalog) QueryUpdatable(q *query.SelectStmt, temptable bool) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !temptable && q != nil && c.queryUpdatableLocked(q, 0, true)
}

// queryUpdatableLocked is viewUpdatableLocked for a view's query. A view
// whose items read no column (SELECT a + 1 AS c, SELECT 1 FROM t) has
// nothing to update, as in MySQL. For a check option (updateOnly) a view
// that takes UPDATE but not INSERT or DELETE counts.
func (c *Catalog) queryUpdatableLocked(v *query.SelectStmt, depth int, updateOnly bool) bool {
	readsColumn := false
	for _, col := range v.Columns {
		switch unaliased(col).(type) {
		case *query.Identifier, *query.QualifiedIdentifier, *query.StarExpr:
			readsColumn = true
		}
	}
	if !readsColumn {
		return false
	}
	from := v.From
	if from == nil || from.Name == "" || from.Subquery != nil || from.SubqueryStmt != nil || from.JoinGroup != nil ||
		from.JSONTable != nil || len(v.GroupBy) > 0 || v.Having != nil || v.Distinct ||
		v.Limit != nil || v.Offset != nil {
		return false
	}
	if every, insertDelete := query.ViewWriteBlockers(v); every || (insertDelete && !updateOnly) {
		return false
	}
	if len(v.Joins) > 0 {
		// An inner join of base tables is updatable (UPDATE through it
		// changes one of them, the engine's joinViewUpdate), as in MySQL.
		if _, isTable := c.tables[from.Name]; !isTable {
			return false
		}
		for _, j := range v.Joins {
			if j == nil || j.Table == nil || j.Natural || len(j.Using) > 0 || j.Table.Subquery != nil ||
				j.Table.SubqueryStmt != nil || j.Table.JoinGroup != nil || j.Table.JSONTable != nil || j.Table.Lateral {
				return false
			}
			switch j.Type {
			case query.TokenLeft, query.TokenRight, query.TokenOuter, query.TokenFull:
				return false
			}
			if _, isTable := c.tables[j.Table.Name]; !isTable {
				return false
			}
		}
	}
	for _, col := range v.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		if exprHasAggregate(col) {
			return false
		}
	}
	if _, isTable := c.tables[from.Name]; isTable {
		return true
	}
	return c.viewUpdatableLocked(from.Name, depth+1)
}

// viewTemptableRe finds ALGORITHM = TEMPTABLE in a view's CREATE text.
var viewTemptableRe = regexp.MustCompile(`(?i)\bALGORITHM\s*=\s*TEMPTABLE\b`)

var (
	viewAlgorithmRe = regexp.MustCompile(`(?i)\bALGORITHM\s*=\s*(UNDEFINED|MERGE|TEMPTABLE)\b`)
	viewSecurityRe  = regexp.MustCompile(`(?i)\bSQL\s+SECURITY\s+(DEFINER|INVOKER)\b`)
)

// viewAlgorithm is the ALGORITHM a view was created with (UNDEFINED by
// default), read from its CREATE VIEW text before AS.
func viewAlgorithm(sql string) string {
	if m := viewAlgorithmRe.FindStringSubmatch(viewHead(sql)); m != nil {
		return strings.ToUpper(m[1])
	}
	return "UNDEFINED"
}

// viewSecurity is a view's SQL SECURITY (DEFINER by default). It was
// always reported DEFINER, so a dump of an INVOKER view made it run with
// its definer's privileges in MySQL.
func viewSecurity(sql string) string {
	if m := viewSecurityRe.FindStringSubmatch(viewHead(sql)); m != nil {
		return strings.ToUpper(m[1])
	}
	return "DEFINER"
}

// viewHead is the CREATE VIEW text before the view's body, so a body
// mentioning ALGORITHM or SQL SECURITY in a string does not count.
func viewHead(sql string) string {
	if i := viewHeadEndRe.FindStringIndex(sql); i != nil {
		return sql[:i[0]]
	}
	return sql
}

var viewHeadEndRe = regexp.MustCompile(`(?i)\bVIEW\b`)

// viewCheckOptionRe finds WITH [CASCADED | LOCAL] CHECK OPTION ending a
// view's CREATE text.
var viewCheckOptionRe = regexp.MustCompile(`(?is)\bWITH\s+(?:CASCADED\s+|LOCAL\s+)?CHECK\s+OPTION\s*;?\s*$`)

// viewCheckOptionKind is information_schema.VIEWS.CHECK_OPTION for a
// view's stored text: NONE, LOCAL or CASCADED (WITH CHECK OPTION alone).
func viewCheckOptionKind(sql string) string {
	m := viewCheckOptionRe.FindString(sql)
	switch {
	case m == "":
		return "NONE"
	case regexp.MustCompile(`(?i)\bLOCAL\b`).MatchString(m):
		return "LOCAL"
	}
	return "CASCADED"
}

// ViewHasCheckOption reports whether view name was created WITH CHECK
// OPTION: rows written through it must satisfy its WHERE.
func (c *Catalog) ViewHasCheckOption(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return viewCheckOptionRe.MatchString(c.viewSQL[name])
}

var viewLocalCheckOptionRe = regexp.MustCompile(`(?is)\bWITH\s+LOCAL\s+CHECK\s+OPTION\s*;?\s*$`)

// ViewCheckOption is view name's check option: "CASCADED" (WITH [CASCADED]
// CHECK OPTION), "LOCAL", or "" without one.
func (c *Catalog) ViewCheckOption(name string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	text := c.viewSQL[name]
	switch {
	case !viewCheckOptionRe.MatchString(text):
		return ""
	case viewLocalCheckOptionRe.MatchString(text):
		return "LOCAL"
	}
	return "CASCADED"
}

// ViewIsTemptable reports whether view name was created with ALGORITHM =
// TEMPTABLE, which MySQL never writes through.
func (c *Catalog) ViewIsTemptable(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.viewTemptableLocked(name)
}

func (c *Catalog) viewTemptableLocked(name string) bool {
	return viewTemptableRe.MatchString(c.viewSQL[name])
}
