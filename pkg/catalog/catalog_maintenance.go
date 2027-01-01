package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/logger"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"os"
	"regexp"
	"strings"
	"time"
)

func (c *Catalog) ListTables() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	tables := make([]string, 0, len(c.tables))
	for name := range c.tables {
		tables = append(tables, name)
	}
	return tables
}

// Save persists the catalog: every definition, then every tree's pages.
// The definitions are stored under the exclusive catalog lock and the
// trees and pages written under the shared one, so reads go on while the
// pages reach the disk: every DDL persists the schema through Save, and
// holding the exclusive lock across the page writes stalled every
// statement of the server after each DDL (TestCreateIndexDoesNotBlockReads).
// Writers that may change trees meanwhile are the caller's to keep out
// (persistSchema holds flushMu exclusively).
func (c *Catalog) Save() error {
	c.mu.Lock()
	err := c.saveDefinitionsLocked()
	c.mu.Unlock()
	if err != nil {
		return err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.flushSavedLocked()
}

// saveLocked is Save with c.mu held exclusively (PrefixAdoption.Save).
func (c *Catalog) saveLocked() error {
	if err := c.saveDefinitionsLocked(); err != nil {
		return err
	}
	return c.flushSavedLocked()
}

// saveDefinitionsLocked stores every object's definition in the catalog
// tree; c.mu is held exclusively.
func (c *Catalog) saveDefinitionsLocked() error {
	// Save table definitions to catalog tree
	for _, tableDef := range c.tables {
		if tableDef.Temporary {
			continue
		}
		if err := c.storeTableDef(tableDef); err != nil {
			return fmt.Errorf("failed to save table definition %s: %w", tableDef.Name, err)
		}
	}

	for _, indexDef := range c.indexes {
		if indexDef.Temporary {
			continue
		}
		if err := c.storeIndexDef(indexDef); err != nil {
			return fmt.Errorf("failed to save index definition %s: %w", indexDef.Name, err)
		}
	}

	for foreignTableName, foreignTableDef := range c.foreignTables {
		if err := c.storeForeignTableDef(foreignTableDef); err != nil {
			return fmt.Errorf("failed to save foreign table definition %s: %w", foreignTableName, err)
		}
	}

	for viewName, viewQuery := range c.views {
		if c.viewTemporary[viewName] {
			continue
		}
		sql := c.viewSQL[viewName]
		if strings.TrimSpace(sql) == "" {
			sql = createViewSQL(viewName, viewQuery)
		}
		if err := c.storeViewDef(viewName, sql); err != nil {
			return fmt.Errorf("failed to save view definition %s: %w", viewName, err)
		}
	}

	for triggerName, trigger := range c.triggers {
		sql := c.triggerSQL[triggerName]
		if strings.TrimSpace(sql) == "" {
			sql = createTriggerSQL(trigger)
		}
		if err := c.storeTriggerDef(triggerName, sql); err != nil {
			return fmt.Errorf("failed to save trigger definition %s: %w", triggerName, err)
		}
	}

	for procedureName, procedure := range c.procedures {
		sql := c.procedureSQL[procedureName]
		if strings.TrimSpace(sql) == "" {
			sql = createProcedureSQL(procedure)
		}
		if err := c.storeProcedureDef(procedureName, sql); err != nil {
			return fmt.Errorf("failed to save procedure definition %s: %w", procedureName, err)
		}
	}

	if err := c.saveEventsLocked(); err != nil {
		return err
	}

	for materializedViewName, materializedView := range c.materializedViews {
		sql := c.materializedViewSQL[materializedViewName]
		if strings.TrimSpace(sql) == "" {
			sql = createMaterializedViewSQL(materializedViewName, materializedView.Query)
		}
		if err := c.storeMaterializedViewDef(materializedViewName, sql, materializedView); err != nil {
			return fmt.Errorf("failed to save materialized view definition %s: %w", materializedViewName, err)
		}
	}

	// Save vector index definitions
	for _, vid := range c.vectorIndexes {
		if err := c.storeVectorIndexDef(vid); err != nil {
			return fmt.Errorf("failed to save vector index definition %s: %w", vid.Name, err)
		}
	}

	// Save full-text and JSON index definitions (incl. their inverted indexes),
	// otherwise they were silently lost on disk reopen.
	for _, fts := range c.ftsIndexes {
		if err := c.storeFTSIndexDef(fts); err != nil {
			return fmt.Errorf("failed to save full-text index definition %s: %w", fts.Name, err)
		}
	}
	for _, ji := range c.jsonIndexes {
		if err := c.storeJSONIndexDef(ji); err != nil {
			return fmt.Errorf("failed to save JSON index definition %s: %w", ji.Name, err)
		}
	}

	if c.enableRLS && c.rlsManager != nil {
		for _, tableName := range c.rlsManager.ListEnabledTables() {
			if err := c.storeRLSEnabledTable(tableName); err != nil {
				return fmt.Errorf("failed to save RLS enabled table %s: %w", tableName, err)
			}
		}
		for _, policy := range c.rlsManager.ListPolicies() {
			if err := c.storeRLSPolicyDef(policy); err != nil {
				return fmt.Errorf("failed to save RLS policy %s on %s: %w", policy.Name, policy.TableName, err)
			}
		}
	}

	return nil
}

// flushSavedLocked writes the catalog tree, every table and index tree and
// the buffer pool's dirty pages; c.mu is held, shared at least.
func (c *Catalog) flushSavedLocked() error {
	// Flush the catalog B+Tree's in-memory data to its page
	if c.tree != nil {
		if err := c.tree.Flush(); err != nil {
			return fmt.Errorf("failed to flush catalog tree: %w", err)
		}
	}

	// Flush all table B+Trees to their pages
	if err := c.flushTableTreesLocked(); err != nil {
		return fmt.Errorf("failed to flush table trees: %w", err)
	}

	if err := c.flushIndexTreesLocked(); err != nil {
		return fmt.Errorf("failed to flush index trees: %w", err)
	}

	// Write the pool's dirty pages to disk. FlushDirty does not hold the
	// pool's lock during the writes (FlushAll did, and every read needing
	// a page waited for the whole flush); the callers keep page writers
	// out meanwhile (flushMu), as checkpoints do.
	if c.pool != nil {
		if err := c.pool.FlushDirty(); err != nil {
			return fmt.Errorf("failed to flush buffer pool: %w", err)
		}
	}

	return nil
}

type persistedSQLDef struct {
	Name string `json:"name"`
	SQL  string `json:"sql"`
	// Created is a routine's or view's creation time (Unix seconds; a
	// trigger's in nanoseconds): ROUTINES' CREATED/LAST_ALTERED,
	// TRIGGERS' CREATED, TABLES' CREATE_TIME of a view.
	Created int64 `json:"created,omitempty"`
	// Order is a trigger's firing order key when FOLLOWS/PRECEDES placed
	// it or a trigger of its group (triggerOrderKey); absent otherwise.
	Order int64 `json:"order,omitempty"`
	// SQLMode is the sql_mode the definition was created under (present
	// even when empty); absent for definitions that kept none.
	SQLMode *string `json:"sql_mode,omitempty"`
	// CharsetClient and CollationConnection are the session's
	// character_set_client and collation_connection when the view,
	// trigger or routine was created (creationCharsets).
	CharsetClient       string `json:"charset_client,omitempty"`
	CollationConnection string `json:"collation_connection,omitempty"`
}

type persistedMaterializedViewDef struct {
	Name        string                   `json:"name"`
	SQL         string                   `json:"sql"`
	Columns     []string                 `json:"columns"`
	Data        []map[string]interface{} `json:"data"`
	LastRefresh int64                    `json:"last_refresh"`
}

func (c *Catalog) storeViewDef(name string, sql string) error {
	return c.storeSQLDef("view:"+name, name, sql, c.viewCreated[name])
}

func (c *Catalog) storeTriggerDef(name string, sql string) error {
	def := persistedSQLDef{Name: name, SQL: strings.TrimSpace(sql), Created: c.triggerCreated[name], Order: c.triggerOrder[name]}
	if t := c.triggers[name]; t != nil {
		def.SQLMode = t.SQLMode
	}
	def.CharsetClient, def.CollationConnection = c.creationCharsets["trg:"+name][0], c.creationCharsets["trg:"+name][1]
	data, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("trg:"+name), data)
	}
	return nil
}

func (c *Catalog) storeProcedureDef(name string, sql string) error {
	def := persistedSQLDef{Name: name, SQL: strings.TrimSpace(sql), Created: c.routineCreated[name]}
	if p := c.procedures[name]; p != nil {
		def.SQLMode = p.SQLMode
	}
	def.CharsetClient, def.CollationConnection = c.creationCharsets["proc:"+name][0], c.creationCharsets["proc:"+name][1]
	data, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("proc:"+name), data)
	}
	return nil
}

func (c *Catalog) deleteCatalogDef(key string) error {
	if c.tree == nil {
		return nil
	}
	if err := c.tree.Delete([]byte(key)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	return nil
}

func (c *Catalog) storeMaterializedViewDef(name string, sql string, mv *MaterializedViewDef) error {
	def := persistedMaterializedViewDef{
		Name: name,
		SQL:  strings.TrimSpace(sql),
	}
	if mv != nil {
		def.Columns = cloneStringSlice(mv.Columns)
		def.Data = mv.Data
		def.LastRefresh = mv.LastRefresh.UnixNano()
	}
	data, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("mv:"+name), data)
	}
	return nil
}

func (c *Catalog) storeSQLDef(key string, name string, sql string, created int64) error {
	def := persistedSQLDef{Name: name, SQL: strings.TrimSpace(sql), Created: created}
	def.CharsetClient, def.CollationConnection = c.creationCharsets[key][0], c.creationCharsets[key][1]
	data, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte(key), data)
	}
	return nil
}

func (c *Catalog) storeVectorIndexDef(vid *VectorIndexDef) error {
	key := []byte("vec:" + vid.Name)
	data, err := json.Marshal(vid)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put(key, data)
	}
	return nil
}

func (c *Catalog) storeFTSIndexDef(fts *FTSIndexDef) error {
	data, err := json.Marshal(fts)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("fts:"+fts.Name), data)
	}
	return nil
}

func (c *Catalog) storeJSONIndexDef(ji *JSONIndexDef) error {
	data, err := json.Marshal(ji)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("json:"+ji.Name), data)
	}
	return nil
}

func (c *Catalog) storeForeignTableDef(ft *ForeignTableDef) error {
	data, err := json.Marshal(ft)
	if err != nil {
		return err
	}
	if c.tree != nil {
		return c.tree.Put([]byte("ft:"+ft.TableName), data)
	}
	return nil
}

func (c *Catalog) storeRLSEnabledTable(tableName string) error {
	if c.tree != nil {
		return c.tree.Put([]byte("rlst:"+strings.ToLower(tableName)), []byte(`{"enabled":true}`))
	}
	return nil
}

func (c *Catalog) storeRLSPolicyDef(policy *security.Policy) error {
	if policy == nil {
		return nil
	}
	data, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	if c.tree != nil {
		key := "rlsp:" + strings.ToLower(policy.TableName) + ":" + strings.ToLower(policy.Name)
		return c.tree.Put([]byte(key), data)
	}
	return nil
}

func (c *Catalog) Load() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tree == nil {
		return nil
	}
	if c.tables == nil {
		c.tables = make(map[string]*TableDef)
	}
	if c.tableTrees == nil {
		c.tableTrees = make(map[string]btree.TreeStore)
	}
	if c.indexes == nil {
		c.indexes = make(map[string]*IndexDef)
	}
	if c.indexTrees == nil {
		c.indexTrees = make(map[string]btree.TreeStore)
	}
	if c.views == nil {
		c.views = make(map[string]*query.SelectStmt)
	}
	if c.triggers == nil {
		c.triggers = make(map[string]*query.CreateTriggerStmt)
	}
	if c.procedures == nil {
		c.procedures = make(map[string]*query.CreateProcedureStmt)
	}
	if c.materializedViews == nil {
		c.materializedViews = make(map[string]*MaterializedViewDef)
	}
	c.loadSchemaCollationLocked()
	if c.foreignTables == nil {
		c.foreignTables = make(map[string]*ForeignTableDef)
	}

	// Load table definitions from catalog tree
	// Table data is loaded on-demand via the buffer pool
	iter, err := c.tree.Scan([]byte("tbl:"), []byte("tbl;"))
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.HasNext() {
		keyStr, value, err := iter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read table metadata: %w", err)
		}

		// Parse key to get table name
		if !strings.HasPrefix(keyStr, "tbl:") {
			continue
		}
		tableName := strings.TrimPrefix(keyStr, "tbl:")

		// Unmarshal table definition
		var tableDef TableDef
		if err := json.Unmarshal(value, &tableDef); err != nil {
			return fmt.Errorf("load catalog: failed to parse table metadata %s: %w", tableName, err)
		}

		repairStoredCaseTexts(&tableDef)
		// Restore DEFAULT and CHECK expressions from persisted strings
		for i := range tableDef.Columns {
			if tableDef.Columns[i].Default != "" && tableDef.Columns[i].defaultExpr == nil {
				parsed, err := parseStoredExpression(tableDef.Columns[i].Default, tableDef.Columns)
				switch {
				case err != nil && legacyUnreadableExpr(tableDef.Columns[i].Default):
					// Earlier versions stored a DEFAULT with a subquery
					// (MySQL's 3769, refused now) as Go's text of the node;
					// the column opens without it.
					unreadableDefault(tableName, &tableDef.Columns[i], err)
				case err != nil:
					return fmt.Errorf(
						"load catalog: failed to parse default expression for table %s column %s: %w",
						tableName,
						tableDef.Columns[i].Name,
						err,
					)
				default:
					tableDef.Columns[i].defaultExpr = parsed
				}
			}
			if err := loadGeneratedExpr(tableName, &tableDef.Columns[i]); err != nil {
				return err
			}
			if tableDef.Columns[i].OnUpdate != "" && tableDef.Columns[i].onUpdateExpr == nil {
				parsed, err := parseStoredExpression(tableDef.Columns[i].OnUpdate, tableDef.Columns)
				if err != nil {
					return fmt.Errorf(
						"load catalog: failed to parse ON UPDATE expression for table %s column %s: %w",
						tableName,
						tableDef.Columns[i].Name,
						err,
					)
				}
				tableDef.Columns[i].onUpdateExpr = parsed
			}
			if tableDef.Columns[i].CheckStr != "" && tableDef.Columns[i].Check == nil {
				parsed, err := parseStoredExpression(tableDef.Columns[i].CheckStr, tableDef.Columns)
				if err != nil && legacyUnreadableExpr(tableDef.Columns[i].CheckStr) {
					// A column CHECK with a subquery from an earlier
					// version: not enforced (Check stays nil), kept as text.
					logger.Warnf("load catalog: check of column %s of table %s cannot be read (%v); it is not enforced", tableDef.Columns[i].Name, tableName, err)
				} else if err != nil {
					return fmt.Errorf(
						"load catalog: failed to parse check expression for table %s column %s: %w",
						tableName,
						tableDef.Columns[i].Name,
						err,
					)
				}
				tableDef.Columns[i].Check = parsed
			}
		}
		for i := range tableDef.Checks {
			if tableDef.Checks[i].CheckStr != "" && tableDef.Checks[i].Check == nil {
				parsed, err := parseStoredExpression(tableDef.Checks[i].CheckStr, tableDef.Columns)
				if err != nil && legacyUnreadableExpr(tableDef.Checks[i].CheckStr) {
					// Earlier versions stored a CHECK with a subquery (MySQL's
					// 3815, refused now) as Go's text of the node; the table
					// opens with the check kept but not enforced rather than
					// the database failing to open.
					unreadableCheck(tableName, &tableDef.Checks[i], err)
					continue
				}
				if err != nil {
					return fmt.Errorf(
						"load catalog: failed to parse check constraint for table %s constraint %s: %w",
						tableName,
						tableDef.Checks[i].Name,
						err,
					)
				}
				tableDef.Checks[i].Check = parsed
			}
		}

		// Create or open B+Tree for the table
		var tableTree btree.TreeStore
		if tableDef.RootPageID != 0 {
			tree, err := btree.OpenBTreeStrict(c.pool, tableDef.RootPageID)
			if err != nil {
				return fmt.Errorf("load catalog: failed to open tree for table %s: %w", tableName, err)
			}
			tableTree = tree
		} else {
			tree, err := btree.NewBTree(c.pool)
			if err != nil {
				return fmt.Errorf("load catalog: failed to create tree for table %s: %w", tableName, err)
			}
			tableDef.RootPageID = tree.RootPageID()
			tableTree = tree
		}

		// Build column index cache
		tableDef.buildColumnIndexCache()
		c.tables[tableName] = &tableDef
		normalizeTableCollations(&tableDef)
		c.noteCollation(tableDef.Columns)
		c.tableTrees[tableName] = tableTree
	}

	// Restore partition trees: their roots live in each table's Partition
	// metadata (PartitionDef.RootPageID) — there is no per-partition TableDef,
	// so the main-table load above cannot see them. A root of 0 (a partition
	// that never held a row, written by an older version) gets its tree here,
	// under exclusive access: creating it on first INSERT wrote the shared
	// tree map and table definition under only the read lock.
	for _, tableDef := range c.tables {
		if tableDef.Partition == nil {
			continue
		}
		created := false
		for i := range tableDef.Partition.Partitions {
			pd := &tableDef.Partition.Partitions[i]
			if pd.RootPageID == 0 {
				partTree, err := btree.NewBTree(c.pool)
				if err != nil {
					return fmt.Errorf("load catalog: failed to create partition %s:%s: %w", tableDef.Name, pd.Name, err)
				}
				pd.RootPageID = partTree.RootPageID()
				c.tableTrees[tableDef.Name+":"+pd.Name] = partTree
				created = true
				continue
			}
			partTree, err := btree.OpenBTreeStrict(c.pool, pd.RootPageID)
			if err != nil {
				return fmt.Errorf("load catalog: failed to open partition %s:%s: %w", tableDef.Name, pd.Name, err)
			}
			c.tableTrees[tableDef.Name+":"+pd.Name] = partTree
		}
		if created {
			if err := c.storeTableDef(tableDef); err != nil {
				return fmt.Errorf("load catalog: failed to persist partition roots of %s: %w", tableDef.Name, err)
			}
		}
	}

	// Load regular B-tree index definitions after tables so orphaned/corrupt
	// metadata cannot resurrect indexes for missing tables.
	idxIter, err := c.tree.Scan([]byte("idx:"), []byte("idx;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan index metadata: %w", err)
	}
	defer idxIter.Close()
	for idxIter.HasNext() {
		keyStr, value, err := idxIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read index metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "idx:") {
			continue
		}

		indexName := strings.TrimPrefix(keyStr, "idx:")
		var indexDef IndexDef
		if err := json.Unmarshal(value, &indexDef); err != nil {
			return fmt.Errorf("load catalog: failed to parse index metadata %s: %w", indexName, err)
		}
		if indexDef.Name == "" {
			indexDef.Name = indexName
		}
		table, tableExists := c.tables[indexDef.TableName]
		if !tableExists {
			continue
		}

		var indexTree btree.TreeStore
		if indexDef.RootPageID != 0 {
			indexTree, err = btree.OpenBTreeStrict(c.pool, indexDef.RootPageID)
			if err != nil {
				return fmt.Errorf("load catalog: failed to open index %s: %w", indexDef.Name, err)
			}
		} else {
			indexTree, err = btree.NewBTree(c.pool)
			if err != nil {
				return fmt.Errorf("load catalog: failed to create index %s: %w", indexDef.Name, err)
			}
			indexDef.RootPageID = indexTree.RootPageID()
			for _, tableTree := range c.tableDataTreesLocked(table) {
				if err := c.populateIndexLocked(indexTree, &indexDef, table, tableTree); err != nil {
					return fmt.Errorf("load catalog: failed to populate index %s: %w", indexDef.Name, err)
				}
			}
		}

		c.indexes[indexDef.Name] = &indexDef
		c.indexTrees[indexDef.Name] = indexTree
	}

	foreignTableIter, err := c.tree.Scan([]byte("ft:"), []byte("ft;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan foreign table metadata: %w", err)
	}
	defer foreignTableIter.Close()
	for foreignTableIter.HasNext() {
		keyStr, value, err := foreignTableIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read foreign table metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "ft:") {
			continue
		}
		foreignTableName := strings.TrimPrefix(keyStr, "ft:")
		var ft ForeignTableDef
		if err := json.Unmarshal(value, &ft); err != nil {
			return fmt.Errorf("load catalog: failed to parse foreign table metadata %s: %w", foreignTableName, err)
		}
		if ft.TableName == "" {
			ft.TableName = foreignTableName
		}
		if _, tableExists := c.tables[ft.TableName]; tableExists {
			continue
		}
		c.foreignTables[ft.TableName] = &ft
	}

	viewIter, err := c.tree.Scan([]byte("view:"), []byte("view;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan view metadata: %w", err)
	}
	defer viewIter.Close()
	if c.viewSQL == nil {
		c.viewSQL = make(map[string]string)
	}
	if c.viewTemporary == nil {
		c.viewTemporary = make(map[string]bool)
	}
	for viewIter.HasNext() {
		keyStr, value, err := viewIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read view metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "view:") {
			continue
		}
		viewName := strings.TrimPrefix(keyStr, "view:")
		def, err := decodePersistedSQLDef(keyStr, "view:", value)
		if err == nil {
			c.noteCreationCharset(keyStr, def.CharsetClient, def.CollationConnection)
		}
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse view metadata %s: %w", viewName, err)
		}
		if def.SQL == "" {
			return fmt.Errorf("load catalog: missing SQL for view metadata %s", viewName)
		}
		parsed, err := query.Parse(def.SQL)
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse view SQL %s: %w", viewName, err)
		}
		viewStmt, ok := parsed.(*query.CreateViewStmt)
		if !ok || viewStmt.Query == nil {
			return fmt.Errorf("load catalog: invalid view metadata %s", viewName)
		}
		name := viewStmt.Name
		if name == "" {
			name = def.Name
		}
		c.views[name] = viewStmt.Query
		c.viewSQL[name] = strings.TrimSpace(def.SQL)
		c.viewTemporary[name] = false
		if def.Created > 0 {
			if c.viewCreated == nil {
				c.viewCreated = make(map[string]int64)
			}
			c.viewCreated[name] = def.Created
		}
	}

	triggerIter, err := c.tree.Scan([]byte("trg:"), []byte("trg;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan trigger metadata: %w", err)
	}
	defer triggerIter.Close()
	if c.triggerSQL == nil {
		c.triggerSQL = make(map[string]string)
	}
	for triggerIter.HasNext() {
		keyStr, value, err := triggerIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read trigger metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "trg:") {
			continue
		}
		triggerName := strings.TrimPrefix(keyStr, "trg:")
		def, err := decodePersistedSQLDef(keyStr, "trg:", value)
		if err == nil {
			c.noteCreationCharset(keyStr, def.CharsetClient, def.CollationConnection)
		}
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse trigger metadata %s: %w", triggerName, err)
		}
		if def.SQL == "" {
			return fmt.Errorf("load catalog: missing SQL for trigger metadata %s", triggerName)
		}
		parsed, err := query.Parse(def.SQL)
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse trigger SQL %s: %w", triggerName, err)
		}
		triggerStmt, ok := parsed.(*query.CreateTriggerStmt)
		if !ok {
			return fmt.Errorf("load catalog: invalid trigger metadata %s", triggerName)
		}
		if _, tableOK := c.tables[triggerStmt.Table]; !tableOK {
			if _, viewOK := c.views[triggerStmt.Table]; !viewOK {
				// DROP TABLE used to leave the table's triggers behind; such
				// a database must still open. The orphan is not loaded.
				logger.Warnf("load catalog: skipping trigger %s: its table or view %s does not exist", triggerName, triggerStmt.Table)
				continue
			}
		}
		name := triggerStmt.Name
		if name == "" {
			name = def.Name
		}
		triggerStmt.RawSQL = strings.TrimSpace(def.SQL)
		triggerStmt.SQLMode = def.SQLMode
		c.triggers[name] = triggerStmt
		c.triggerSQL[name] = triggerStmt.RawSQL
		if def.Created > 0 {
			if c.triggerCreated == nil {
				c.triggerCreated = make(map[string]int64)
			}
			c.triggerCreated[name] = def.Created
		}
		if def.Order != 0 {
			if c.triggerOrder == nil {
				c.triggerOrder = make(map[string]int64)
			}
			c.triggerOrder[name] = def.Order
		}
	}

	if err := c.loadEventsLocked(); err != nil {
		return err
	}

	procedureIter, err := c.tree.Scan([]byte("proc:"), []byte("proc;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan procedure metadata: %w", err)
	}
	defer procedureIter.Close()
	if c.procedureSQL == nil {
		c.procedureSQL = make(map[string]string)
	}
	for procedureIter.HasNext() {
		keyStr, value, err := procedureIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read procedure metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "proc:") {
			continue
		}
		procedureName := strings.TrimPrefix(keyStr, "proc:")
		def, err := decodePersistedSQLDef(keyStr, "proc:", value)
		if err == nil {
			c.noteCreationCharset(keyStr, def.CharsetClient, def.CollationConnection)
		}
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse procedure metadata %s: %w", procedureName, err)
		}
		if def.SQL == "" {
			return fmt.Errorf("load catalog: missing SQL for procedure metadata %s", procedureName)
		}
		parsed, err := query.Parse(def.SQL)
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse procedure SQL %s: %w", procedureName, err)
		}
		procedureStmt, ok := parsed.(*query.CreateProcedureStmt)
		if !ok {
			return fmt.Errorf("load catalog: invalid procedure metadata %s", procedureName)
		}
		name := RoutineKey(procedureStmt.Name, procedureStmt.IsFunction)
		if procedureStmt.Name == "" {
			name = def.Name
		}
		procedureStmt.RawSQL = strings.TrimSpace(def.SQL)
		procedureStmt.SQLMode = def.SQLMode
		c.procedures[name] = procedureStmt
		c.procedureSQL[name] = procedureStmt.RawSQL
		if def.Created > 0 {
			if c.routineCreated == nil {
				c.routineCreated = make(map[string]int64)
			}
			c.routineCreated[name] = def.Created
		}
	}
	c.refreshStoredFunctions()

	materializedViewIter, err := c.tree.Scan([]byte("mv:"), []byte("mv;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan materialized view metadata: %w", err)
	}
	defer materializedViewIter.Close()
	if c.materializedViewSQL == nil {
		c.materializedViewSQL = make(map[string]string)
	}
	for materializedViewIter.HasNext() {
		keyStr, value, err := materializedViewIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read materialized view metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "mv:") {
			continue
		}
		materializedViewName := strings.TrimPrefix(keyStr, "mv:")
		var def persistedMaterializedViewDef
		if err := json.Unmarshal(value, &def); err != nil {
			return fmt.Errorf("load catalog: failed to parse materialized view metadata %s: %w", materializedViewName, err)
		}
		if def.Name == "" {
			def.Name = materializedViewName
		}
		def.SQL = strings.TrimSpace(def.SQL)
		if def.SQL == "" {
			return fmt.Errorf("load catalog: missing SQL for materialized view metadata %s", materializedViewName)
		}
		parsed, err := query.Parse(def.SQL)
		if err != nil {
			return fmt.Errorf("load catalog: failed to parse materialized view SQL %s: %w", materializedViewName, err)
		}
		materializedViewStmt, ok := parsed.(*query.CreateMaterializedViewStmt)
		if !ok || materializedViewStmt.Query == nil {
			return fmt.Errorf("load catalog: invalid materialized view metadata %s", materializedViewName)
		}
		name := materializedViewStmt.Name
		if name == "" {
			name = def.Name
		}
		lastRefresh := time.Time{}
		if def.LastRefresh != 0 {
			lastRefresh = time.Unix(0, def.LastRefresh)
		}
		c.materializedViews[name] = &MaterializedViewDef{
			Name:        name,
			Columns:     cloneStringSlice(def.Columns),
			Query:       materializedViewStmt.Query,
			Data:        def.Data,
			LastRefresh: lastRefresh,
		}
		c.materializedViewSQL[name] = def.SQL
	}

	// Load vector index definitions from catalog tree
	vecIter, err := c.tree.Scan([]byte("vec:"), []byte("vec;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan vector index metadata: %w", err)
	}
	defer vecIter.Close()
	for vecIter.HasNext() {
		key, value, err := vecIter.Next()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read vector index metadata: %w", err)
		}
		keyStr := string(key)
		if !strings.HasPrefix(keyStr, "vec:") {
			continue
		}
		vectorIndexName := strings.TrimPrefix(keyStr, "vec:")
		var vid VectorIndexDef
		if err := json.Unmarshal(value, &vid); err != nil {
			return fmt.Errorf("load catalog: failed to parse vector index metadata %s: %w", vectorIndexName, err)
		}
		if vid.Name == "" {
			vid.Name = vectorIndexName
		}
		if vid.HNSW != nil {
			vid.HNSW.RebuildEntryPoint()
		}
		c.vectorIndexes[vid.Name] = &vid
	}

	// Load full-text index definitions.
	ftsIter, err := c.tree.Scan([]byte("fts:"), []byte("fts;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan full-text index metadata: %w", err)
	}
	defer ftsIter.Close()
	for ftsIter.HasNext() {
		key, value, err := ftsIter.Next()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read full-text index metadata: %w", err)
		}
		keyStr := string(key)
		if !strings.HasPrefix(keyStr, "fts:") {
			continue
		}
		name := strings.TrimPrefix(keyStr, "fts:")
		var fts FTSIndexDef
		if err := json.Unmarshal(value, &fts); err != nil {
			return fmt.Errorf("load catalog: failed to parse full-text index metadata %s: %w", name, err)
		}
		if fts.Name == "" {
			fts.Name = name
		}
		if fts.Index == nil {
			fts.Index = make(map[string][]int64)
		}
		c.ftsIndexes[fts.Name] = &fts
	}

	// Load JSON index definitions.
	jsonIter, err := c.tree.Scan([]byte("json:"), []byte("json;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan JSON index metadata: %w", err)
	}
	defer jsonIter.Close()
	for jsonIter.HasNext() {
		key, value, err := jsonIter.Next()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read JSON index metadata: %w", err)
		}
		keyStr := string(key)
		if !strings.HasPrefix(keyStr, "json:") {
			continue
		}
		name := strings.TrimPrefix(keyStr, "json:")
		var ji JSONIndexDef
		if err := json.Unmarshal(value, &ji); err != nil {
			return fmt.Errorf("load catalog: failed to parse JSON index metadata %s: %w", name, err)
		}
		if ji.Name == "" {
			ji.Name = name
		}
		if ji.Index == nil {
			ji.Index = make(map[string][]int64)
		}
		c.jsonIndexes[ji.Name] = &ji
	}

	rlsTableIter, err := c.tree.Scan([]byte("rlst:"), []byte("rlst;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan RLS table metadata: %w", err)
	}
	defer rlsTableIter.Close()
	for rlsTableIter.HasNext() {
		keyStr, _, err := rlsTableIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read RLS table metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "rlst:") {
			continue
		}
		tableName := strings.TrimPrefix(keyStr, "rlst:")
		if !c.hasTableLocked(tableName) {
			continue
		}
		if c.rlsManager == nil {
			c.rlsManager = security.NewManager()
		}
		c.enableRLS = true
		c.rlsManager.EnableTable(tableName)
	}

	rlsPolicyIter, err := c.tree.Scan([]byte("rlsp:"), []byte("rlsp;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan RLS policy metadata: %w", err)
	}
	defer rlsPolicyIter.Close()
	for rlsPolicyIter.HasNext() {
		keyStr, value, err := rlsPolicyIter.NextString()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read RLS policy metadata: %w", err)
		}
		if !strings.HasPrefix(keyStr, "rlsp:") {
			continue
		}
		var policy security.Policy
		if err := json.Unmarshal(value, &policy); err != nil {
			return fmt.Errorf("load catalog: failed to parse RLS policy metadata %s: %w", keyStr, err)
		}
		if policy.Name == "" || policy.TableName == "" {
			return fmt.Errorf("load catalog: invalid RLS policy metadata %s", keyStr)
		}
		if !c.hasTableLocked(policy.TableName) {
			continue
		}
		if c.rlsManager == nil {
			c.rlsManager = security.NewManager()
		}
		c.enableRLS = true
		if err := c.rlsManager.CreatePolicy(&policy); err != nil {
			return fmt.Errorf("load catalog: failed to restore RLS policy %s on %s: %w", policy.Name, policy.TableName, err)
		}
	}

	return nil
}

func (c *Catalog) hasTableLocked(tableName string) bool {
	if _, exists := c.tables[tableName]; exists {
		return true
	}
	for existing := range c.tables {
		if strings.EqualFold(existing, tableName) {
			return true
		}
	}
	return false
}

// SaveData exports all table schemas and row data as JSON files to dir.
// It writes a schema.json containing all table definitions and one <table>.json
// per table containing key/value data.
func (c *Catalog) SaveData(dir string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if err := prepareCatalogDataDir(dir, true); err != nil {
		return fmt.Errorf("save data: cannot create directory %s: %w", dir, err)
	}

	// Export schema
	schema := map[string]interface{}{
		"tables":        c.tables,
		"vectorIndexes": c.vectorIndexes,
	}
	schemaData, err := json.MarshalIndent(schema, "", "  ")
	if err != nil {
		return fmt.Errorf("save data: failed to marshal schema: %w", err)
	}
	schemaPath, err := catalogDataFilePath(dir, "schema.json")
	if err != nil {
		return fmt.Errorf("save data: invalid schema path: %w", err)
	}
	if err := writeCatalogDataFileAtomic(schemaPath, schemaData, 0600); err != nil {
		return fmt.Errorf("save data: failed to write schema.json: %w", err)
	}

	// Export each table's data
	for tableName, tree := range c.tableTrees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("save data: failed to scan table %s: %w", tableName, err)
		}

		var keys [][]byte
		var values [][]byte
		for iter.HasNext() {
			k, v, iterErr := iter.Next()
			if iterErr != nil {
				iter.Close()
				return fmt.Errorf("save data: failed to read from table %s: %w", tableName, iterErr)
			}
			if k == nil {
				break
			}
			keys = append(keys, k)
			values = append(values, v)
		}
		iter.Close()

		tableData := map[string]interface{}{
			"keys":   keys,
			"values": values,
		}
		data, err := json.Marshal(tableData)
		if err != nil {
			return fmt.Errorf("save data: failed to marshal table %s: %w", tableName, err)
		}
		dataPath, err := catalogDataFilePath(dir, tableName+".json")
		if err != nil {
			return fmt.Errorf("save data: invalid data path for table %s: %w", tableName, err)
		}
		if err := writeCatalogDataFileAtomic(dataPath, data, 0600); err != nil {
			return fmt.Errorf("save data: failed to write %s.json: %w", tableName, err)
		}
	}

	return nil
}

// LoadSchema reads schema.json from dir and recreates the table definitions
// and their B+Trees in the catalog.
func (c *Catalog) LoadSchema(dir string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := prepareCatalogDataDir(dir, false); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("load schema: invalid data directory: %w", err)
	}

	schemaPath, err := catalogDataFilePath(dir, "schema.json")
	if err != nil {
		return fmt.Errorf("load schema: invalid schema path: %w", err)
	}
	data, err := readCatalogDataFile(schemaPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // no schema file, nothing to load
		}
		return fmt.Errorf("load schema: failed to read %s: %w", schemaPath, err)
	}

	var schema struct {
		Tables        map[string]*TableDef       `json:"tables"`
		VectorIndexes map[string]*VectorIndexDef `json:"vectorIndexes"`
	}
	if err := json.Unmarshal(data, &schema); err != nil {
		return fmt.Errorf("load schema: failed to parse %s: %w", schemaPath, err)
	}

	for name, tableDef := range schema.Tables {
		repairStoredCaseTexts(tableDef)
		// Restore DEFAULT and CHECK expressions from persisted strings
		for i := range tableDef.Columns {
			if tableDef.Columns[i].Default != "" && tableDef.Columns[i].defaultExpr == nil {
				parsed, parseErr := parseStoredExpression(tableDef.Columns[i].Default, tableDef.Columns)
				switch {
				case parseErr != nil && legacyUnreadableExpr(tableDef.Columns[i].Default):
					unreadableDefault(name, &tableDef.Columns[i], parseErr) // see the catalog load
				case parseErr != nil:
					return fmt.Errorf(
						"load schema: failed to parse default expression for table %s column %s: %w",
						name,
						tableDef.Columns[i].Name,
						parseErr,
					)
				default:
					tableDef.Columns[i].defaultExpr = parsed
				}
			}
			if err := loadGeneratedExpr(name, &tableDef.Columns[i]); err != nil {
				return err
			}
			if tableDef.Columns[i].OnUpdate != "" && tableDef.Columns[i].onUpdateExpr == nil {
				parsed, parseErr := parseStoredExpression(tableDef.Columns[i].OnUpdate, tableDef.Columns)
				if parseErr != nil {
					return fmt.Errorf(
						"load schema: failed to parse ON UPDATE expression for table %s column %s: %w",
						name,
						tableDef.Columns[i].Name,
						parseErr,
					)
				}
				tableDef.Columns[i].onUpdateExpr = parsed
			}
			if tableDef.Columns[i].CheckStr != "" && tableDef.Columns[i].Check == nil {
				parsed, parseErr := parseStoredExpression(tableDef.Columns[i].CheckStr, tableDef.Columns)
				if parseErr != nil && legacyUnreadableExpr(tableDef.Columns[i].CheckStr) {
					logger.Warnf("load schema: check of column %s of table %s cannot be read (%v); it is not enforced", tableDef.Columns[i].Name, name, parseErr)
				} else if parseErr != nil {
					return fmt.Errorf(
						"load schema: failed to parse check expression for table %s column %s: %w",
						name,
						tableDef.Columns[i].Name,
						parseErr,
					)
				}
				tableDef.Columns[i].Check = parsed
			}
		}
		for i := range tableDef.Checks {
			if tableDef.Checks[i].CheckStr != "" && tableDef.Checks[i].Check == nil {
				parsed, parseErr := parseStoredExpression(tableDef.Checks[i].CheckStr, tableDef.Columns)
				if parseErr != nil && legacyUnreadableExpr(tableDef.Checks[i].CheckStr) {
					unreadableCheck(name, &tableDef.Checks[i], parseErr) // see the catalog load
					continue
				}
				if parseErr != nil {
					return fmt.Errorf(
						"load schema: failed to parse check constraint for table %s constraint %s: %w",
						name,
						tableDef.Checks[i].Name,
						parseErr,
					)
				}
				tableDef.Checks[i].Check = parsed
			}
		}
		tableDef.buildColumnIndexCache()

		// Create or open B+Tree for the table
		var tableTree btree.TreeStore
		if tableDef.RootPageID != 0 && c.pool != nil {
			tree, err := btree.OpenBTreeStrict(c.pool, tableDef.RootPageID)
			if err != nil {
				tree, err = btree.NewBTree(c.pool)
				if err != nil {
					return fmt.Errorf("load schema: failed to create replacement tree for %s: %w", name, err)
				}
				tableDef.RootPageID = tree.RootPageID()
			}
			tableTree = tree
		} else {
			var tree *btree.BTree
			if c.pool != nil {
				tree, err = btree.NewBTree(c.pool)
				if err != nil {
					return fmt.Errorf("load schema: failed to create tree for %s: %w", name, err)
				}
				tableDef.RootPageID = tree.RootPageID()
			}
			if tree != nil {
				tableTree = tree
			}
		}

		// Persist to catalog tree
		if c.tree != nil {
			if err := c.storeTableDef(tableDef); err != nil {
				return fmt.Errorf("load schema: failed to persist table definition %s: %w", name, err)
			}
		}

		c.tables[name] = tableDef
		if tableTree != nil {
			c.tableTrees[name] = tableTree
		}
	}

	// Restore vector indexes and rebuild entry points
	for name, vid := range schema.VectorIndexes {
		if vid.HNSW != nil {
			vid.HNSW.RebuildEntryPoint()
		}
		c.vectorIndexes[name] = vid
	}

	return nil
}

// LoadData reads <table>.json data files from dir and inserts rows into the tables.
// Each file contains keys/values arrays that are put directly into the table's B+Tree.
func (c *Catalog) LoadData(dir string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := prepareCatalogDataDir(dir, false); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("load data: invalid data directory: %w", err)
	}

	for tableName := range c.tables {
		dataPath, err := catalogDataFilePath(dir, tableName+".json")
		if err != nil {
			return fmt.Errorf("load data: invalid data path for table %s: %w", tableName, err)
		}
		data, err := readCatalogDataFile(dataPath)
		if err != nil {
			if os.IsNotExist(err) {
				continue // no data file for this table
			}
			return fmt.Errorf("load data: failed to read %s: %w", dataPath, err)
		}

		var tableData struct {
			Keys   [][]byte `json:"keys"`
			Values [][]byte `json:"values"`
		}
		if err := json.Unmarshal(data, &tableData); err != nil {
			return fmt.Errorf("load data: failed to parse %s: %w", dataPath, err)
		}
		if len(tableData.Keys) != len(tableData.Values) {
			return fmt.Errorf(
				"load data: mismatched key/value counts for table %s: %d keys, %d values",
				tableName,
				len(tableData.Keys),
				len(tableData.Values),
			)
		}

		tree, exists := c.tableTrees[tableName]
		if !exists {
			// Create tree if missing
			if c.pool != nil {
				tree, err = btree.NewBTree(c.pool)
				if err != nil {
					return fmt.Errorf("load data: failed to create tree for %s: %w", tableName, err)
				}
				c.tableTrees[tableName] = tree
			} else {
				return fmt.Errorf("load data: table %s has no tree and catalog has no buffer pool", tableName)
			}
		}

		for i, key := range tableData.Keys {
			if err := tree.Put(key, tableData.Values[i]); err != nil {
				return fmt.Errorf("load data: failed to insert into %s: %w", tableName, err)
			}
		}
	}

	return nil
}

// Vacuum removes expired tombstones from every table tree. Like
// VacuumTable it reads the trees under the catalog lock and vacuums them
// without it: rows are deleted in place, each under its commit lock.
func (c *Catalog) Vacuum(retentionHorizon time.Duration) error {
	defer c.ExitTreeReader(c.EnterTreeReader()) // trees read without c.mu (catalog_dropped_tree_pages.go)
	c.mu.RLock()
	trees := make(map[string]btree.TreeStore, len(c.tableTrees))
	for name, tree := range c.tableTrees {
		trees[name] = tree
	}
	c.mu.RUnlock()

	horizonSec := time.Now().Add(-retentionHorizon).Unix()
	for name, tree := range trees {
		if err := c.vacuumTree(name, tree, horizonSec); err != nil {
			return err
		}
	}

	// Index trees hold no soft-deleted entries, so there is nothing to remove
	// from them. (They used to be copied into new trees, which lost index
	// updates committed by transactions still holding the old tree.)

	return nil
}

// VacuumTable vacuums a specific table and its partitions. retentionHorizon specifies
// the minimum age of a soft-deleted row before it is physically removed.
//
// It looks the trees up under the catalog lock and vacuums them without
// it, so statements keep running while a large table is scanned
// (autovacuum runs it in the background): the tree is concurrent, and each
// row is removed under its commit lock only if it still holds the scanned
// tombstone. Holding c.mu while taking commit locks deadlocked the server:
// a commit holds its commit locks and waits for forUpdateMu, which column
// DDL holds while it waits for c.mu.
func (c *Catalog) VacuumTable(tableName string, retentionHorizon time.Duration) error {
	defer c.ExitTreeReader(c.EnterTreeReader()) // trees read without c.mu (catalog_dropped_tree_pages.go)
	c.mu.RLock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		c.mu.RUnlock()
		return err
	}
	treeNames := table.getPartitionTreeNames()
	trees := make([]btree.TreeStore, len(treeNames))
	for i, name := range treeNames {
		trees[i] = c.tableTrees[name]
	}
	c.mu.RUnlock()

	horizonSec := time.Now().Add(-retentionHorizon).Unix()
	for i, name := range treeNames {
		if trees[i] == nil {
			continue
		}
		if err := c.vacuumTree(name, trees[i], horizonSec); err != nil {
			return err
		}
	}
	return nil
}

// vacuumExtractDeletedAt extracts the deleted_at timestamp from a row's
// version metadata. Decoding (rather than scanning bytes) keeps this correct
// for both plain and binary-marker rows; numCols=0 skips row-data handling,
// so the cost is bounded by JSON version parsing during vacuum rebuilds.
func vacuumExtractDeletedAt(data []byte) (int64, bool) {
	vrow, err := decodeVersionedRow(data, 0)
	if err != nil {
		return 0, false
	}
	return vrow.Version.DeletedAt, true
}

// vacuumTree removes, in place, the soft-deleted rows of one table tree
// whose deleted_at timestamp is at or before horizonSec. Rows deleted more
// recently are retained for AS OF SYSTEM TIME temporal history.
//
// It used to copy the surviving rows into a new tree and swap it in. A
// transaction that had written to the table before the swap still held the
// old tree and applied its COMMIT there, so its committed writes vanished
// (AutoVacuum runs this in the background by default), and every vacuum
// leaked the old tree's pages. Deleting in place keeps the tree, its root page
// and every holder valid; the tree's next flush releases the pages it no
// longer needs.
//
// A row is deleted only if it still holds the scanned tombstone, checked under
// the row's commit lock, so a concurrent COMMIT that rewrote the key is kept.
// Must be called without c.mu: it takes commit locks (lock order: commit
// locks, forUpdateMu, c.mu). A tree dropped meanwhile only loses tombstones.
const (
	vacuumBatchMaxEntries = 4096
	vacuumBatchMaxBytes   = 4 << 20 // 4 MiB cap per pass to prevent OOM on large deletes
)

func (c *Catalog) vacuumTree(name string, tree btree.TreeStore, horizonSec int64) error {

	// Commits go on during the scan; tombstones they write after this
	// point are kept in the count.
	c.vacuumMu.RLock()
	deadBefore := c.deadTuples[name]
	c.vacuumMu.RUnlock()

	type entry struct {
		key   []byte
		value []byte
	}
	dead := make([]entry, 0, 256)
	var liveCount, retained int64
	var resumeKey []byte

	// Process tombstones in bounded memory chunks so vacuuming a table after
	// millions of deletes never buffers the entire table in RAM. Closing the
	// iterator before deleting each batch avoids mutating a B+Tree under an
	// open cursor.
	for {
		iter, err := tree.Scan(resumeKey, nil)
		if err != nil {
			return fmt.Errorf("vacuum: failed to scan table %s: %w", name, err)
		}

		dead = dead[:0]
		batchBytes := 0
		var lastKey []byte
		hitBatchLimit := false

		for iter.HasNext() {
			key, value, iterErr := iter.Next()
			if iterErr != nil {
				iter.Close()
				return fmt.Errorf("vacuum: failed to read entry from table %s: %w", name, iterErr)
			}
			if key == nil {
				break
			}
			lastKey = append(lastKey[:0], key...)
			// Apply retention horizon: live rows and rows deleted after the horizon
			// are kept — recent tombstones protect AS OF SYSTEM TIME history.
			deletedAt, ok := vacuumExtractDeletedAt(value)
			if ok && deletedAt > 0 && deletedAt <= horizonSec {
				dead = append(dead, entry{key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
				batchBytes += len(key) + len(value)
				if len(dead) >= vacuumBatchMaxEntries || batchBytes >= vacuumBatchMaxBytes {
					hitBatchLimit = true
					break
				}
				continue
			}
			if ok && deletedAt > 0 {
				retained++ // within the retention horizon
			}
			liveCount++
		}
		iter.Close()

		for _, e := range dead {
			if err := c.vacuumDeleteIfUnchanged(tree, name, e.key, e.value); err != nil {
				return err
			}
		}

		if !hitBatchLimit || len(lastKey) == 0 {
			break
		}
		// Advance strictly past lastKey (lexicographically smallest key > lastKey).
		resumeKey = append(append([]byte(nil), lastKey...), 0)
	}

	c.ensureVacuumMaps()
	c.vacuumMu.Lock()
	newer := c.deadTuples[name] - deadBefore
	if newer < 0 {
		newer = 0
	}
	c.deadTuples[name] = retained + newer
	c.liveTuples[name] = liveCount - retained
	c.vacuumMu.Unlock()

	return nil
}

// vacuumDeleteIfUnchanged deletes key from tree if it still holds tombstone.
func (c *Catalog) vacuumDeleteIfUnchanged(tree btree.TreeStore, treeName string, key, tombstone []byte) error {
	shard := c.commitLockIdx(treeName, string(key))
	c.commitMu[shard].Lock()
	defer c.commitMu[shard].Unlock()
	current, err := tree.Get(key)
	if errors.Is(err, btree.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("vacuum: failed to re-read entry in table %s: %w", treeName, err)
	}
	if !bytes.Equal(current, tombstone) {
		return nil
	}
	if err := tree.Delete(key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return fmt.Errorf("vacuum: failed to remove entry from table %s: %w", treeName, err)
	}
	return nil
}

// noteCommittedTombstones counts the soft-deleted rows a commit wrote as
// dead tuples. Only the direct DELETE path counted them, and a disk
// database commits every DELETE through a transaction, so autovacuum never
// found a table to vacuum and deleted rows piled up in memory and on disk.
// Only a key's last write counts (a DELETE then INSERT of it is live).
func (c *Catalog) noteCommittedTombstones(ts *catalogTxnState) {
	// Each key's last write only (a map of every write's position took
	// O(writes) memory at COMMIT).
	var dead map[string]int64
	ts.eachLatestWrite(func(pw PendingWrite) bool {
		if bytesContainDeletedAt(pw.Value) {
			if dead == nil {
				dead = make(map[string]int64)
			}
			dead[pw.TreeName]++
		}
		return true
	})
	c.addDeadTuples(dead)
}

// addDeadTuples adds committed tombstones per table tree.
func (c *Catalog) addDeadTuples(dead map[string]int64) {
	if len(dead) == 0 {
		return
	}
	c.vacuumMu.Lock()
	for name, n := range dead {
		c.deadTuples[name] += n
	}
	c.vacuumMu.Unlock()
}

// CountDeadTuples sets each table tree's dead-tuple count from its
// soft-deleted rows. The counts are kept in memory only, so after an open
// autovacuum saw no dead rows until new deletes passed its threshold.
func (c *Catalog) CountDeadTuples() { c.CountDeadTuplesUntil(nil) }

// CountDeadTuplesUntil is CountDeadTuples stopping early once stop reports
// true (the database is closing).
func (c *Catalog) CountDeadTuplesUntil(stop func() bool) {
	defer c.ExitTreeReader(c.EnterTreeReader()) // trees read without c.mu (catalog_dropped_tree_pages.go)
	// The trees are read without the catalog lock (a long read lock froze
	// every statement behind a queued DDL) and a batch at a time
	// (ScanUnordered: a full Scan copied each table into memory).
	c.mu.RLock()
	trees := make(map[string]btree.TreeStore, len(c.tableTrees))
	for name, tree := range c.tableTrees {
		trees[name] = tree
	}
	c.mu.RUnlock()
	counts := make(map[string]int64, len(trees))
	for name, tree := range trees {
		var iter btree.TreeIterator
		var err error
		if u, ok := tree.(interface {
			ScanUnordered() (btree.TreeIterator, error)
		}); ok {
			iter, err = u.ScanUnordered()
		} else {
			iter, err = tree.Scan(nil, nil)
		}
		if err != nil {
			continue
		}
		var n int64
		for iter.HasNext() {
			if stop != nil && n%1024 == 0 && stop() {
				iter.Close()
				return
			}
			key, value, err := iter.Next()
			if err != nil || key == nil {
				break
			}
			if bytesContainDeletedAt(value) {
				n++
			}
		}
		iter.Close()
		counts[name] = n
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	c.ensureVacuumMaps()
	c.vacuumMu.Lock()
	for name, n := range counts {
		if _, live := c.tableTrees[name]; live {
			c.deadTuples[name] += n // tombstones counted meanwhile add up: a heuristic
		}
	}
	c.vacuumMu.Unlock()
}

// GetDeadTupleRatio returns the ratio of dead tuples to total tuples for a table.
// A ratio of 0.0 means no dead tuples; 1.0 means all tuples are dead.
func (c *Catalog) GetDeadTupleRatio(tableName string) float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.deadTupleRatioLocked(tableName)
}

// deadTupleRatioLocked is GetDeadTupleRatio for callers holding c.mu. Lock
// order is c.mu -> vacuumMu, as in the write paths that count tuples.
// GetDeadTupleRatio took vacuumMu and then c.mu through GetTable, and
// ListTablesNeedingVacuum called it holding c.mu.RLock: a recursive read
// lock, so a DDL statement queued between the two froze the catalog for
// good (every later statement waited behind it).
func (c *Catalog) deadTupleRatioLocked(tableName string) float64 {
	names := []string{tableName}
	if table, err := c.getTableLocked(tableName); err == nil {
		names = table.getPartitionTreeNames()
	}
	c.vacuumMu.RLock()
	defer c.vacuumMu.RUnlock()
	// The trees' key counts are the total: live tuples are counted only by
	// the direct INSERT path and vacuum, so dead/(dead+live) read 1.0 for
	// any table written through transactions.
	var dead, total int64
	for _, name := range names {
		dead += c.deadTuples[name]
		if tree, ok := c.tableTrees[name]; ok {
			total += int64(tree.Size())
		}
	}
	if total == 0 {
		total = dead
		for _, name := range names {
			total += c.liveTuples[name]
		}
	}
	if total == 0 || dead == 0 {
		return 0
	}
	if dead > total {
		return 1
	}
	return float64(dead) / float64(total)
}

// ListTablesNeedingVacuum returns table names whose dead tuple ratio exceeds threshold.
func (c *Catalog) ListTablesNeedingVacuum(threshold float64) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []string
	seen := make(map[string]bool)
	for name := range c.tableTrees {
		// Strip partition suffix to get base table name
		baseName := name
		if idx := strings.Index(name, ":"); idx > 0 {
			baseName = name[:idx]
		}
		if seen[baseName] {
			continue
		}
		seen[baseName] = true
		if c.deadTupleRatioLocked(baseName) >= threshold {
			result = append(result, baseName)
		}
	}
	return result
}

// Analyze computes per-column statistics (row count, null count, distinct count,
// min/max values) for a table. The scan phase runs WITHOUT holding c.mu so that
// concurrent DML is not blocked. The catalog lock is held only briefly: once to
// read the tree reference, and once to write the computed stats. The trade-off
// is that if the table is dropped between the scan and the stats write, the
// stats write is silently skipped — this is safe because a dropped table's stats
// are irrelevant.
func (c *Catalog) Analyze(tableName string) error {
	defer c.ExitTreeReader(c.EnterTreeReader()) // trees read without c.mu (catalog_dropped_tree_pages.go)
	// Phase 1: acquire catalog lock to read table/tree reference.
	c.mu.Lock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	tree, exists := c.tableTrees[tableName]
	if !exists {
		c.mu.Unlock()
		return fmt.Errorf("table %s has no data", tableName)
	}
	// A copy: ALTER TABLE may change the table's columns while the scan
	// runs without the lock.
	columns := append([]ColumnDef(nil), table.Columns...)
	c.mu.Unlock()

	// Phase 2: scan WITHOUT holding c.mu — allows concurrent DML.
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return err
	}
	defer iter.Close()

	var rowCount int64
	// Analyze each column - first pass: collect all values
	columnValues := make(map[string][]interface{})
	nullCounts := make(map[string]int64)

	for iter.HasNext() {
		_, value, iterErr := iter.Next()
		if iterErr != nil {
			return fmt.Errorf("analyze: failed to read row: %w", iterErr)
		}
		if value == nil {
			break
		}
		vrow, err := decodeVersionedRow(value, len(columns))
		if err != nil {
			return fmt.Errorf("analyze: failed to decode row in table %s: %w", tableName, err)
		}
		rowCount++
		rowSlice := vrow.Data
		for i, col := range columns {
			if i >= len(rowSlice) || rowSlice[i] == nil {
				nullCounts[col.Name]++
			} else {
				columnValues[col.Name] = append(columnValues[col.Name], rowSlice[i])
			}
		}
	}

	stats := &StatsTableStats{
		TableName:    tableName,
		RowCount:     uint64(rowCount),
		ColumnStats:  make(map[string]*ColumnStats),
		LastAnalyzed: time.Now(),
	}

	// Analyze each column
	for _, col := range columns {
		values := columnValues[col.Name]
		colStats := &ColumnStats{
			ColumnName: col.Name,
		}

		// Count distinct values
		valueSet := make(map[string]bool)
		for _, val := range values {
			valueSet[ValueToStringKey(val)] = true
		}

		distinctCount, err := catalogUint64Len(len(valueSet), "distinct value count")
		if err != nil {
			return err
		}
		nullCount, err := catalogUint64Count(nullCounts[col.Name], "null count")
		if err != nil {
			return err
		}
		colStats.DistinctCount = distinctCount
		colStats.NullCount = nullCount

		// Find min/max
		if len(values) > 0 {
			minVal := values[0]
			maxVal := values[0]
			for _, val := range values[1:] {
				if catalogCompareValues(val, minVal) < 0 {
					minVal = val
				}
				if catalogCompareValues(val, maxVal) > 0 {
					maxVal = val
				}
			}
			colStats.MinValue = minVal
			colStats.MaxValue = maxVal
		}

		stats.ColumnStats[col.Name] = colStats
	}

	// Phase 3: write stats under catalog lock. If the table was dropped while the
	// scan was running, the tree lookup will fail and we skip the write.
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tableTrees[tableName]; !exists {
		return nil // table dropped during scan; stats are irrelevant
	}
	c.stats[tableName] = stats
	return nil
}

// ReferencedPages returns every page referenced by the catalog's trees: the
// catalog tree itself, every table and partition tree and every index tree.
// It fails if a tree's pages cannot be enumerated, so a caller never treats
// a page it cannot see as free.
func (c *Catalog) ReferencedPages() ([]uint32, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	trees := make([]btree.TreeStore, 0, 1+len(c.tableTrees)+len(c.indexTrees))
	trees = append(trees, c.tree)
	for _, tree := range c.tableTrees {
		trees = append(trees, tree)
	}
	for _, tree := range c.indexTrees {
		trees = append(trees, tree)
	}
	var pages []uint32
	for _, tree := range trees {
		bt, ok := tree.(*btree.BTree)
		if !ok || bt == nil {
			return nil, fmt.Errorf("cannot enumerate the pages of a %T tree", tree)
		}
		pages = append(pages, bt.PageIDs()...)
	}
	return pages, nil
}

// ReferencedRoots returns the root (header) page of every tree the catalog
// uses: its own tree and every table and index tree.
func (c *Catalog) ReferencedRoots() []uint32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	roots := make([]uint32, 0, 1+len(c.tableTrees)+len(c.indexTrees))
	roots = append(roots, c.tree.RootPageID())
	for _, tree := range c.tableTrees {
		roots = append(roots, tree.RootPageID())
	}
	for _, tree := range c.indexTrees {
		roots = append(roots, tree.RootPageID())
	}
	return roots
}

// AllTreesPaged reports whether every tree the catalog uses is a paged
// B+tree (docs/PAGED_STORAGE_PLAN.md).
func (c *Catalog) AllTreesPaged() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	paged := func(t btree.TreeStore) bool {
		bt, ok := t.(*btree.BTree)
		return ok && bt.IsPaged()
	}
	if !paged(c.tree) {
		return false
	}
	for _, t := range c.tableTrees {
		if !paged(t) {
			return false
		}
	}
	for _, t := range c.indexTrees {
		if !paged(t) {
			return false
		}
	}
	return true
}

// parseStoredExpression parses a stored DEFAULT, ON UPDATE or CHECK text.
// Texts written before identifiers were quoted (exprToSQL) can name a
// column after a keyword without backticks (`order >= 0`, the check of an
// UNSIGNED column named order), which no longer parses: the database
// failed to open. Such names are quoted and the text parsed again.
var likeEscapeOutside = regexp.MustCompile(`\) ESCAPE ('(?:[^'\\]|''|\\.)*')`)

func parseStoredExpression(text string, cols []ColumnDef) (query.Expression, error) {
	parsed, err := query.ParseExpression(text)
	if err == nil {
		repairSimpleCase(parsed)
		return parsed, nil
	}
	// "(a LIKE b) ESCAPE 'c'" (the ESCAPE written after the parentheses by
	// older versions) is "(a LIKE b ESCAPE 'c')".
	repaired := likeEscapeOutside.ReplaceAllString(text, " ESCAPE $1)")
	for _, col := range cols {
		if !query.NeedsQuoting(col.Name) {
			continue
		}
		re, reErr := regexp.Compile("(?i)(^|[^`\\w.])(" + regexp.QuoteMeta(col.Name) + ")([^`\\w]|$)")
		if reErr != nil {
			continue
		}
		// Twice: adjacent matches share a boundary character.
		for i := 0; i < 2; i++ {
			repaired = re.ReplaceAllString(repaired, "${1}`${2}`${3}")
		}
	}
	if repaired == text {
		return nil, err
	}
	if parsed, err2 := query.ParseExpression(repaired); err2 == nil {
		repairSimpleCase(parsed)
		return parsed, nil
	}
	return nil, err
}

// legacyUnreadableExpr reports stored expression text holding Go's
// printing of an AST node ("&{...}"), which exprToSQL wrote for
// subqueries before CHECK and DEFAULT refused them. Other text that does
// not parse is corruption and still fails the open.
func legacyUnreadableExpr(text string) bool {
	return strings.Contains(text, "&{")
}

// unreadableCheck keeps a stored CHECK whose text does not parse as NOT
// ENFORCED (its expression is unknown) and says so in the log.
func unreadableCheck(table string, chk *CheckDef, err error) {
	chk.Check = nil
	chk.NotEnforced = true
	logger.Warnf("load catalog: check constraint %s of table %s cannot be read (%v); it is kept NOT ENFORCED", chk.Name, table, err)
}

// unreadableDefault drops a stored DEFAULT whose text does not parse (its
// expression is unknown) and says so in the log.
func unreadableDefault(table string, col *ColumnDef, err error) {
	logger.Warnf("load catalog: default of column %s of table %s cannot be read (%v); the column has no default", col.Name, table, err)
	col.Default = ""
	col.defaultExpr = nil
	col.DefaultIsExpr = false
}
