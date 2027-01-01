// Package catalog provides table management and query execution for CobaltDB.
// It handles table creation, indexing, constraints, and SQL query processing.
//
// The Catalog is the central component that manages all database metadata
// and provides the query execution engine.
//
// Example usage:
//
//	tree := btree.NewBTree()
//	catalog := catalog.New(tree, nil, nil)
//
//	// Create a table
//	err := catalog.CreateTable("users", []catalog.Column{
//	    {Name: "id", Type: "INTEGER", PrimaryKey: true},
//	    {Name: "name", Type: "TEXT", NotNull: true},
//	})
//
//	// Execute a query
//	result, err := catalog.ExecuteQuery("SELECT * FROM users WHERE id = ?", 1)
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"reflect"
	"strconv"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/cache"
	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/parallel"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
	"io"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrTableExists    = errors.New("table already exists")
	ErrTableNotFound  = errors.New("table not found")
	ErrColumnNotFound = errors.New("column not found")
	ErrIndexExists    = errors.New("index already exists")
	ErrIndexNotFound  = errors.New("index not found")
)

// TableDef represents a table definition
// PartitionInfo stores table partitioning configuration
type PartitionInfo struct {
	Type       query.PartitionType `json:"type"`
	Column     string              `json:"column"`
	NumParts   int                 `json:"num_parts"`
	Partitions []PartitionDef      `json:"partitions"`
	// Expr is the partitioning expression as SQL (RANGE (YEAR(d))); empty
	// when Column names the partitioning column (parsed once,
	// partitionExprs).
	Expr string `json:"expr,omitempty"`
	// ColumnsForm: declared RANGE COLUMNS / LIST COLUMNS (SHOW CREATE).
	ColumnsForm bool `json:"columns_form,omitempty"`
	// Columns are the columns of RANGE/LIST COLUMNS (a, b) and KEY (a, b)
	// when there are several (Column is the first): rows are partitioned
	// by the tuple of their values.
	Columns []string `json:"column_list,omitempty"`
	// Linear: LINEAR HASH / LINEAR KEY (MySQL's powers-of-two routing);
	// Algorithm: KEY ALGORITHM = 1 (2 is the default, kept as 0).
	Linear    bool `json:"linear,omitempty"`
	Algorithm int  `json:"algorithm,omitempty"`
	// KeyHash: KEY partitions route rows by MySQL's hash of the key
	// columns (mysqlKeyHash, keyHashVersion); 0 keeps the CRC-32
	// placement of KEY tables partitioned before it.
	KeyHash int `json:"key_hash,omitempty"`
}

// partitionExprs caches parsed partitioning expressions by their text
// (read-only ASTs shared by concurrent INSERTs).
var partitionExprs sync.Map

// PartitionDef defines a single partition
type PartitionDef struct {
	Name       string `json:"name"`
	MinValue   int64  `json:"min_value"`
	MaxValue   int64  `json:"max_value"`
	RootPageID uint32 `json:"root_page_id,omitempty"`
	// Bound is a RANGE upper bound that is not an integer (RANGE COLUMNS
	// over dates or strings: VALUES LESS THAN ('2024-01-01')); IsMax marks
	// LESS THAN MAXVALUE.
	Bound string `json:"bound,omitempty"`
	IsMax bool   `json:"is_max,omitempty"`
	// ListKeys are a LIST partition's values (partitionValueKey; "NULL"
	// for NULL; a tuple's keys joined by \x1f, partitionTupleKey).
	ListKeys []string `json:"list_keys,omitempty"`
	// Bounds is a multi-column RANGE COLUMNS partition's upper bound, one
	// value per column (maxValueBound for MAXVALUE).
	Bounds []interface{} `json:"bounds,omitempty"`
	// Comment, MaxRows and MinRows are the partition's display options
	// (query.SinglePartition).
	Comment string `json:"comment,omitempty"`
	MaxRows string `json:"max_rows,omitempty"`
	MinRows string `json:"min_rows,omitempty"`
}

// TableDef holds the schema definition for a table or collection.
type TableDef struct {
	Name      string `json:"name"`
	Comment   string `json:"comment,omitempty"`    // COMMENT='text' table option
	RowFormat string `json:"row_format,omitempty"` // ROW_FORMAT table option, display only
	// Options are the other display-only table options (MAX_ROWS,
	// PACK_KEYS, KEY_BLOCK_SIZE, ...; catalog_table_options.go).
	Options map[string]string `json:"table_options,omitempty"`
	// Histograms are the columns' histogram statistics as MySQL's JSON,
	// by column name (ANALYZE TABLE ... UPDATE HISTOGRAM,
	// catalog_histogram.go).
	Histograms map[string]string `json:"histograms,omitempty"`
	Type       string            `json:"type"` // "table" or "collection"
	Columns    []ColumnDef       `json:"columns"`
	PrimaryKey []string          `json:"primary_key"` // Supports composite PK
	// PrimaryKeyOptions are the PRIMARY KEY's key part options ("(100)"),
	// display only: SHOW CREATE TABLE keeps id(100), or a dump of a long
	// key does not load into MySQL (3072-byte key limit).
	PrimaryKeyOptions []string        `json:"primary_key_options,omitempty"`
	CreatedAt         int64           `json:"created_at"`
	RootPageID        uint32          `json:"root_page_id"`
	ForeignKeys       []ForeignKeyDef `json:"foreign_keys,omitempty"`
	Checks            []CheckDef      `json:"check_constraints,omitempty"`
	AutoIncSeq        int64           `json:"auto_inc_seq"`        // Per-table auto-increment counter
	Partition         *PartitionInfo  `json:"partition,omitempty"` // Table partitioning info
	Collation         string          `json:"collation,omitempty"` // default collation of text columns (COLLATE= table option)
	// ForeignCharset: the default collation was declared in a character
	// set other than utf8mb4/utf8mb3 (ColumnDef.ForeignCharset).
	ForeignCharset bool `json:"foreign_charset,omitempty"`
	Temporary      bool `json:"-"` // Session-local table, not persisted
	// Performance: cache column indices (not persisted)
	columnIndices map[string]int `json:"-"`
}

// MarshalJSON serializes the table definition, reading AutoIncSeq atomically.
// Concurrent buffered inserts advance AutoIncSeq with sync/atomic outside
// Catalog.mu, so a plain reflective json.Marshal of the struct races with
// those writers (observed via catalog.Save during hot backups). The embedded
// alias suppresses its own auto_inc_seq field (the shallower explicit field
// wins under Go's JSON field-conflict rules), so the encoder never reads the
// atomic field non-atomically.
func (t *TableDef) MarshalJSON() ([]byte, error) {
	type tableDefAlias TableDef
	return json.Marshal(&struct {
		*tableDefAlias
		AutoIncSeq int64 `json:"auto_inc_seq"`
	}{
		tableDefAlias: (*tableDefAlias)(t),
		AutoIncSeq:    atomic.LoadInt64(&t.AutoIncSeq),
	})
}

type CheckDef struct {
	Name     string           `json:"name,omitempty"`
	CheckStr string           `json:"check_str"`
	Check    query.Expression `json:"-"`
	// NotEnforced keeps a CHECK declared NOT ENFORCED (or altered to it)
	// without checking it, as MySQL does.
	NotEnforced bool `json:"not_enforced,omitempty"`
}

// ForeignTableDef represents a foreign table definition
type ForeignTableDef struct {
	TableName string            `json:"table_name"`
	Columns   []ColumnDef       `json:"columns"`
	Wrapper   string            `json:"wrapper"`
	Options   map[string]string `json:"options"`
}

// ForeignKeyDef represents a foreign key constraint
type ForeignKeyDef struct {
	Name              string   `json:"name,omitempty"`
	Columns           []string `json:"columns"`
	ReferencedTable   string   `json:"referenced_table"`
	ReferencedColumns []string `json:"referenced_columns"`
	OnDelete          string   `json:"on_delete"` // NO ACTION, CASCADE, SET NULL, SET DEFAULT, RESTRICT
	OnUpdate          string   `json:"on_update"` // NO ACTION, CASCADE, SET NULL, SET DEFAULT, RESTRICT
	// NameGenerated marks a name the engine gave an unnamed key (t_ibfk_N):
	// its implicit index is named after the first column, while a key the
	// statement named (even t_ibfk_N) gives the index its name, as in MySQL.
	NameGenerated bool `json:"name_generated,omitempty"`
	// IndexName is FOREIGN KEY index_name (...): the generated index's
	// name when the statement gave the constraint none.
	IndexName string `json:"index_name,omitempty"`
}

// generatedIndexName is the name MySQL gives fk's generated index: the
// constraint's name, else FOREIGN KEY's index_name, else its first column.
func (fk ForeignKeyDef) generatedIndexName() string {
	switch {
	case fk.Name != "" && !fk.NameGenerated:
		return fk.Name
	case fk.IndexName != "":
		return fk.IndexName
	}
	return fk.Columns[0]
}

// ColumnDef represents a column definition
type ColumnDef struct {
	Name string `json:"name"`
	Type string `json:"type"` // INTEGER, TEXT, REAL, BLOB, JSON, BOOLEAN, VECTOR
	// SQLType is the type as declared (DATETIME(6), VARCHAR(255)); empty
	// for columns created before it was recorded. Type is how values are
	// stored; SQLType is what clients are told (information_schema, result
	// metadata).
	SQLType       string           `json:"sql_type,omitempty"`
	NotNull       bool             `json:"not_null"`
	Unique        bool             `json:"unique"`
	PrimaryKey    bool             `json:"primary_key"`
	AutoIncrement bool             `json:"auto_increment"`
	Default       string           `json:"default,omitempty"`
	CheckStr      string           `json:"check_str,omitempty"`  // CHECK expression as SQL text (persisted)
	CheckName     string           `json:"check_name,omitempty"` // Optional CHECK constraint name
	Check         query.Expression `json:"-"`                    // Parsed CHECK expression (not persisted)
	defaultExpr   query.Expression `json:"-"`                    // Parsed DEFAULT expression (not persisted)
	OnUpdate      string           `json:"on_update,omitempty"`  // ON UPDATE expression as SQL text (persisted)
	onUpdateExpr  query.Expression `json:"-"`                    // Parsed ON UPDATE expression (not persisted)
	Generated     string           `json:"generated,omitempty"`  // generated column expression as SQL text (persisted)
	// GeneratedKind is "VIRTUAL" or "STORED" as declared (display only:
	// every generated column is stored); "" for columns made before it
	// was kept, shown as STORED.
	GeneratedKind string `json:"generated_kind,omitempty"`
	// DefaultIsExpr: the DEFAULT was written in parentheses, an
	// expression default (DEFAULT (NOW()) is shown so, not as
	// CURRENT_TIMESTAMP).
	DefaultIsExpr bool             `json:"default_is_expr,omitempty"`
	generatedExpr query.Expression `json:"-"` // Parsed generated column expression (not persisted)
	sourceTbl     string           `json:"-"` // Source table name for JOIN column disambiguation
	// roundScale is a derived DECIMAL column's scale + 1 (0: none): its
	// values are read rounded to the scale, as MySQL materializes AVG(x)
	// and x / y results (derivedRoundValue).
	roundScale    int    `json:"-"`
	jsonExtracted bool   // a derived column of JSON extractions (jsonExtractMarker)
	Collation     string `json:"collation,omitempty"` // Optional column collation name
	// ExplicitCollation marks a collation the column declared (COLLATE),
	// not one taken from its table: SHOW CREATE TABLE writes it with its
	// CHARACTER SET, as MySQL 8 does. Unset for columns of older tables.
	ExplicitCollation bool `json:"explicit_collation,omitempty"`
	// ForeignCharset: the column was declared in a character set other
	// than utf8mb4/utf8mb3 (latin1, ascii, ...), which it stores as UTF-8
	// under the normalized collation (normalizeCollation), so its
	// collation is not MySQL's (catalog_collation_mix.go leaves it alone).
	ForeignCharset bool   `json:"foreign_charset,omitempty"`
	Comment        string `json:"comment,omitempty"`    // COMMENT 'text'
	Dimensions     int    `json:"dimensions,omitempty"` // For VECTOR type: number of dimensions
	// Invisible: MySQL's INVISIBLE column (catalog_invisible.go). Hidden
	// columns hold functional index parts; they are invisible and absent
	// from every metadata view.
	Invisible bool `json:"invisible,omitempty"`
	Hidden    bool `json:"hidden,omitempty"`
	// NoDefault: ALTER COLUMN ... DROP DEFAULT left a nullable column
	// without a default, as MySQL does: an INSERT leaving it out is 1364
	// (non-strict: NULL with the warning), and SHOW CREATE TABLE writes no
	// DEFAULT NULL. SET DEFAULT and MODIFY/CHANGE clear it.
	NoDefault bool `json:"no_default,omitempty"`
	// SRID is a spatial column's SRID attribute: only geometries of that
	// SRID are stored (3643), and SHOW CREATE TABLE writes it.
	SRID *uint32 `json:"srid,omitempty"`
}

// IndexDef represents an index definition
// IndexStatus tracks the lifecycle of an index.
type IndexStatus int

const (
	IndexActive   IndexStatus = iota // fully built and usable
	IndexBuilding                    // metadata created, background population in progress
)

type IndexDef struct {
	Name       string      `json:"name"`
	TableName  string      `json:"table_name"`
	Columns    []string    `json:"columns"`
	Unique     bool        `json:"unique"`
	RootPageID uint32      `json:"root_page_id"`
	Status     IndexStatus `json:"status"`
	Temporary  bool        `json:"-"`
	// Folded: the values of case-insensitive columns are stored folded
	// (catalog_collation.go). Indexes from before collations were honored
	// are not, until REINDEX.
	Folded bool `json:"folded,omitempty"`
	// Invisible: an INVISIBLE index (MySQL 8): maintained and enforced,
	// reported as invisible; ALTER INDEX ... VISIBLE|INVISIBLE sets it.
	Invisible bool `json:"invisible,omitempty"`
	// FoldVersion: the folding rules a folded index's keys were built
	// with (CurrentFoldVersion); older ones are rebuilt on open.
	FoldVersion int `json:"fold_version,omitempty"`
	// NullEntries: a non-unique composite index that holds rows with a
	// NULL in an indexed column (the part is typeTaggedKey(nil)), as
	// MySQL's do, so a prefix lookup on its leading columns finds every
	// row (Laravel's (morph_id, morph_type, deleted_at) keys). Indexes
	// built before it skip such rows and serve prefix lookups only when
	// their other columns are NOT NULL; REINDEX sets it.
	NullEntries bool `json:"null_entries,omitempty"`
	// Hidden: kept by the engine for a constraint (the case-insensitive
	// uniqueness of a primary key); not listed by SHOW INDEX, SHOW CREATE
	// TABLE, information_schema or dumps.
	Hidden bool `json:"hidden,omitempty"`
	// Spatial: declared SPATIAL KEY (an ordinary index over the geometry
	// bytes, shown as SPATIAL by SHOW CREATE TABLE and SHOW INDEX).
	Spatial bool `json:"spatial,omitempty"`
	// Implicit: created by the engine for a foreign key no index served,
	// as InnoDB does; dropped silently when an index the user creates
	// takes its place (DB.dropImplicitIndexes).
	Implicit bool `json:"implicit,omitempty"`
	// ColumnOptions are the key part options per column as written
	// ("(10)", " DESC"; nil when none). Values are indexed in ascending
	// order, and whole except by unique indexes (PrefixLengths); they are
	// kept for SHOW CREATE TABLE, SHOW INDEX and dumps (a TEXT key part
	// needs its length in MySQL).
	ColumnOptions []string `json:"column_options,omitempty"`
	// PrefixLengths: a UNIQUE index whose keys hold the declared column
	// prefixes, per column (0: the whole value; characters for text
	// types, bytes for binary ones), so values are unique within their
	// prefixes as in MySQL (catalog_unique_prefix.go). nil for every other
	// index, and for unique prefix indexes built before prefixes were
	// enforced: their keys hold whole values until REINDEX.
	PrefixLengths []int `json:"prefix_lengths,omitempty"`
	// NullPart: a UNIQUE key CREATE TABLE defined before the PRIMARY KEY
	// that made one of its columns NOT NULL, or one an ALTER TABLE ADD
	// PRIMARY KEY made so. MySQL sorted it with the keys over nullable
	// columns then and keeps that order until the table's next ALTER
	// (indexKeyLess; catalog_key_null_part.go).
	NullPart bool `json:"null_part,omitempty"`
	// Seq orders a table's indexes by creation, as MySQL lists them
	// (0 for indexes created before it was recorded: sorted by name).
	Seq int64 `json:"seq,omitempty"`
	// KeyName is the index's name within its table, as MySQL clients see
	// it, when it differs from Name: index names are catalog-wide here but
	// per table in MySQL, so a name another table uses is stored prefixed
	// with the table name (DisplayName).
	KeyName string `json:"key_name,omitempty"`
	// Comment is the index's COMMENT 'text' (SHOW INDEX Index_comment,
	// SHOW CREATE TABLE).
	Comment string `json:"comment,omitempty"`
}

// DisplayName is the index's name within its table (KeyName, else Name).
func (idx *IndexDef) DisplayName() string {
	if idx.KeyName != "" {
		return idx.KeyName
	}
	return idx.Name
}

// selectColInfo holds information about selected columns in a query
type selectColInfo struct {
	// sourceExpr is the select item (alias removed) this column came
	// from; nil for columns a * expanded into and hidden columns.
	sourceExpr query.Expression
	// orderByKey is ORDER BY item + 1 for a column generated to hold that
	// item's per-row sort key (labelled __orderby_N), 0 for every other
	// column. Generated keys are found by it, never by their label, which
	// a select alias can spell (audit #546 of #65).
	orderByKey    int
	name          string
	tableName     string // table name for JOINs
	index         int
	isAggregate   bool
	aggregateType string           // COUNT, SUM, AVG, MIN, MAX
	aggregateCol  string           // column name for SUM, AVG, MIN, MAX
	aggregateExpr query.Expression // full expression for SUM(expr), AVG(expr), etc.
	approxArg     bool             // SUM/AVG of a DOUBLE: float arithmetic (sumAccumulator.approx)
	bitBinary     bool             // BIT_* of a binary string: bytewise (catalog_bit_aggregate_binary.go)
	bitBytes      int              // the binary argument's length in bytes, 0 unknown
	quietArg      *quietArg        // SUM/AVG of a column read quietly (sumAccumulator.quiet)
	argScale      int              // SUM/AVG argument's declared DECIMAL scale, when argScaleOK
	argScaleOK    bool
	// roundArg: the SUM/AVG argument is rounded to argScale before it is
	// added, as MySQL grouping through a temporary table stores it in a
	// field of its type (computeAggregatesOrdered).
	roundArg         bool
	aggregateArgs    []query.Expression
	aggregateSep     string           // GROUP_CONCAT separator
	aggregateSepOK   bool             // true when GROUP_CONCAT separator was explicit
	aggregateSepExpr query.Expression // GROUP_CONCAT separator expression
	aggregateOrderBy []*query.OrderByExpr
	aggregateFilter  query.Expression
	isDistinct       bool              // for COUNT(DISTINCT col)
	folds            foldKind          // a plain column with a case-insensitive collation (DISTINCT, ORDER BY)
	text             bool              // a character column ORDER BY compares as a string (compareTextValues)
	jsonKind         int               // a column of JSON values the outer ORDER BY sorts in JSON order (markOrderByJSON)
	enum             []string          // a plain ENUM or SET column's orderValues: ORDER BY sorts by position / bit mask (catalog_enum.go)
	isWindow         bool              // true for window functions
	windowExpr       *query.WindowExpr // window function expression
	hasEmbeddedAgg   bool              // true when expression (CASE, etc.) contains aggregate calls
	originalExpr     query.Expression  // the original expression for hasEmbeddedAgg columns

	// embeddedWindows holds window functions nested inside originalExpr (e.g.
	// SUM(x) OVER () + 1); they are computed then substituted during projection.
	embeddedWindows []*query.WindowExpr
}

// TableSnapshot holds all SELECT metadata needed to execute a scan without holding Catalog.mu.
// Captured while the lock is held, then used lock-free during the scan phase.
type TableSnapshot struct {
	Def          *TableDef       // table definition
	Columns      []selectColInfo // column info for projection
	ReturnCols   []string        // output column names
	IndexMatches []string        // row keys matching WHERE index lookup
	UseIndex     bool            // whether index lookup was used
	SchemaVer    uint64          // schema version at capture time (for cache invalidation)
	// BackwardTies: the ORDER BY is one MySQL serves by scanning an index
	// backward, so rows that tie come in descending key order
	// (indexBackwardTies).
	BackwardTies bool
	// CoveringRows holds table-shaped rows decoded solely from a covering
	// index (catalog_covering_index.go); UseCovering bypasses table reads and
	// WHERE re-evaluation because every predicate was verified during index scan.
	CoveringRows [][]interface{}
	UseCovering  bool
	// Sink, when set, takes the scan's result rows as they are read
	// (catalog_row_stream.go); the scan then returns none.
	Sink RowSink
	// sortSink: the rows go to Sink sorted by the ORDER BY, hiddenOrderBy
	// trailing columns dropped (catalog_order_spill.go).
	sortSink      *rowSinkBinding
	hiddenOrderBy int
	// windowSort: the rows go to Sink in their ranking window's order,
	// its values counted on the way (catalog_window_stream.go).
	windowSort []*windowStream
	// filesort: the ORDER BY leaves tied rows in MySQL's filesort order
	// (catalog_filesort_ties.go); nil keeps the stable sort.
	filesort *filesortPlan
}

// MaterializedViewDef represents a materialized view definition
type MaterializedViewDef struct {
	Name        string                   `json:"name"`
	Columns     []string                 `json:"columns"`
	Query       *query.SelectStmt        `json:"query"`
	Data        []map[string]interface{} `json:"data"` // Cached data
	LastRefresh time.Time                `json:"last_refresh"`
}

// StatsTableStats is an alias for table statistics (defined in stats.go)
type StatsTableStats = TableStats

// FTSIndexDef represents a full-text search index definition
type FTSIndexDef struct {
	Name      string   `json:"name"`
	TableName string   `json:"table_name"`
	Columns   []string `json:"columns"`
	// Inverted index: word -> list of row IDs
	Index map[string][]int64 `json:"index"`
	// KeyName: the name within the table (IndexDef.KeyName).
	KeyName string `json:"key_name,omitempty"`
	// Parser: WITH PARSER name ("ngram"), "" for the word parser.
	Parser  string `json:"parser,omitempty"`
	Comment string `json:"comment,omitempty"` // COMMENT 'text'
}

// DisplayName is the index's name within its table (KeyName, else Name).
func (idx *FTSIndexDef) DisplayName() string {
	if idx.KeyName != "" {
		return idx.KeyName
	}
	return idx.Name
}

// JSONIndexDef represents a JSON index definition (GIN-like)
type JSONIndexDef struct {
	Name      string             `json:"name"`
	TableName string             `json:"table_name"`
	Column    string             `json:"column"`              // JSON column name
	Path      string             `json:"path"`                // JSON path expression (e.g., "$.name")
	DataType  string             `json:"data_type"`           // indexed data type: "string", "number", "boolean"
	Index     map[string][]int64 `json:"index"`               // value -> list of row IDs (for string values)
	NumIndex  map[string][]int64 `json:"num_index,omitempty"` // for numeric values (string key to avoid precision issues)
}

// undoAction represents the type of undo operation
type undoAction int

const (
	undoInsert                 undoAction = iota // Undo an INSERT by deleting the key
	undoUpdate                                   // Undo an UPDATE by restoring the old value
	undoDelete                                   // Undo a DELETE by restoring the key/value
	undoCreateTable                              // Undo a CREATE TABLE by dropping the table
	undoDropTable                                // Undo a DROP TABLE by restoring the table
	undoCreateIndex                              // Undo a CREATE INDEX by dropping the index
	undoDropIndex                                // Undo a DROP INDEX by restoring the index
	undoCreateFTSIndex                           // Undo a CREATE FULLTEXT INDEX by dropping the index
	undoDropFTSIndex                             // Undo DROP INDEX for a full-text index by restoring it
	undoCreateVectorIndex                        // Undo a CREATE VECTOR INDEX by dropping the index
	undoDropVectorIndex                          // Undo DROP INDEX for a vector index by restoring it
	undoAlterAddColumn                           // Undo ALTER TABLE ADD COLUMN
	undoAlterDropColumn                          // Undo ALTER TABLE DROP COLUMN
	undoAlterRename                              // Undo ALTER TABLE RENAME
	undoAlterRenameColumn                        // Undo ALTER TABLE RENAME COLUMN
	undoAlterForeignKeys                         // Undo ALTER TABLE ADD/DROP FOREIGN KEY constraint
	undoAlterChecks                              // Undo ALTER TABLE ADD/DROP CHECK constraint
	undoAlterModifyColumn                        // Undo ALTER TABLE MODIFY/ALTER COLUMN: columns, rows, indexes
	undoCreateView                               // Undo CREATE VIEW by dropping the view
	undoDropView                                 // Undo DROP VIEW by restoring the view
	undoCreateTrigger                            // Undo CREATE TRIGGER by dropping the trigger
	undoDropTrigger                              // Undo DROP TRIGGER by restoring the trigger
	undoCreateProcedure                          // Undo CREATE PROCEDURE by dropping the procedure
	undoDropProcedure                            // Undo DROP PROCEDURE by restoring the procedure
	undoCreateMaterializedView                   // Undo CREATE MATERIALIZED VIEW by dropping the view
	undoDropMaterializedView                     // Undo DROP MATERIALIZED VIEW by restoring the view
	undoCreateForeignTable                       // Undo CREATE FOREIGN TABLE by dropping the foreign table
	undoDropForeignTable                         // Undo DROP FOREIGN TABLE by restoring the foreign table
	undoEnableRLSTable                           // Undo ALTER TABLE ENABLE ROW LEVEL SECURITY
	undoCreateRLSPolicy                          // Undo CREATE POLICY by dropping the policy
	undoDropRLSPolicy                            // Undo DROP POLICY by restoring the policy
	undoAlterPrimaryKey                          // Undo ALTER TABLE ADD/DROP PRIMARY KEY: definition and row keys
	undoAlterTableOptions                        // Undo ALTER TABLE DEFAULT CHARSET/COLLATE/COMMENT table options
	undoIndexOrder                               // Undo freezeIndexOrderLocked: the indexes' previous Seq
	undoIndexAttributes                          // Undo ALTER INDEX VISIBLE/INVISIBLE or an in-table rename: indexDef holds the definition before
)

// indexUndoEntry records an index modification for rollback
type indexUndoEntry struct {
	indexName string
	key       []byte
	oldValue  []byte // nil means the key didn't exist (was added); non-nil means it had this value
	wasAdded  bool   // true = key was added (undo = delete), false = key was deleted (undo = put oldValue)
}

// undoEntry records the pre-change state for rollback
type undoEntry struct {
	action       undoAction
	tableName    string
	key          []byte
	oldValue     []byte // nil for INSERT undo (just delete the key)
	newKey       []byte // for undoUpdate that moved the row to a new PK key; delete it on undo
	indexChanges []indexUndoEntry
	// A deferred drop needs an FK coverage check at commit.
	deferredIndexCheck bool
	// freesTrees: a DROP TABLE/INDEX entry whose trees are freed once the
	// transaction commits (catalog_dropped_tree_pages.go).
	freesTrees bool
	// DDL undo fields
	temporaryOwner *TableDef                  // Original temporary table, even across renames and name reuse
	tableDef       *TableDef                  // For undoDropTable: original table definition
	tableTree      btree.TreeStore            // For undoDropTable/direct DML: affected B-tree
	newKeyTree     btree.TreeStore            // undoUpdate: the partition tree the row moved to (nil: tableTree)
	tableIndexes   map[string]*IndexDef       // For undoDropTable: indexes
	tableIdxTrees  map[string]btree.TreeStore // For undoDropTable: index B-trees
	partTrees      map[string]btree.TreeStore // For undoDropTable: a partitioned table's partition trees
	indexDef       *IndexDef                  // For undoDropIndex: original index definition
	indexTree      btree.TreeStore            // For undoDropIndex: original index B-tree
	indexName      string                     // For undoCreateIndex: index name to drop
	ftsIndexDef    *FTSIndexDef               // For undoDropFTSIndex: original full-text index definition
	vectorIndexDef *VectorIndexDef            // For undoDropVectorIndex: original vector index definition
	// ALTER TABLE undo fields
	oldColumns           []ColumnDef                 // For undoAlterAddColumn/undoAlterDropColumn: original columns
	oldForeignKeys       []ForeignKeyDef             // For undoAlterForeignKeys: original foreign keys
	oldChecks            []CheckDef                  // For undoAlterChecks: original check constraints
	oldColumnChecks      []columnCheckState          // For undoAlterChecks: the columns' checks, when a column check was detached
	oldCollation         string                      // For undoAlterTableOptions: original table collation
	oldComment           string                      // For undoAlterTableOptions: original table comment
	oldTableOptions      *savedTableOptions          // For undoAlterTableOptions: original display options (nil: unchanged)
	oldHistogram         *savedColumnHistogram       // Dropped by RENAME, DROP or MODIFY COLUMN
	oldPrimaryKeyColumns []string                    // For undoAlterRenameColumn: original PK name
	oldName              string                      // For undoAlterRename/undoAlterRenameColumn: original name
	newName              string                      // For undoAlterRename/undoAlterRenameColumn: new name
	oldRowData           []struct{ key, val []byte } // For undoAlterAddColumn and undoAlterModifyColumn: original row data
	droppedValues        *droppedColumnValues        // For undoAlterDropColumn: the rows' dropped values
	savedValues          *savedColumnValues          // For undoAlterModifyColumn: the changed rows' old values
	columnOrder          []int                       // For undoAlterModifyColumn of a moved column: the permutation putting the values back
	stripColumns         int                         // For undoAlterAddColumn: the column count to strip the rows back to (stripRowColumns)
	rebuildIndexes       bool                        // For undoAlterModifyColumn: rebuild the table's indexes (collations changed)
	oldIndexSeqs         map[string]int64            // For undoIndexOrder: each index's Seq before the renumbering
	movedRows            *pkRows                     // For undoAlterPrimaryKey: the rows under their old and new keys
	droppedIndexes       map[string]*IndexDef        // For undoAlterDropColumn: dropped indexes
	droppedIdxTrees      map[string]btree.TreeStore  // For undoAlterDropColumn: dropped index trees
	oldAutoIncSeq        int64                       // For undoAlterPrimaryKey: previous AutoIncSeq value
	viewName             string                      // For view undo actions
	viewQuery            *query.SelectStmt           // For undoDropView: original view query
	viewSQL              string                      // For view undo actions
	viewTemporary        bool                        // For temporary view undo actions
	triggerName          string                      // For trigger undo actions
	triggerStmt          *query.CreateTriggerStmt    // For undoDropTrigger: original trigger
	triggerSQL           string                      // For trigger undo actions
	procedureName        string                      // For procedure undo actions
	procedureStmt        *query.CreateProcedureStmt  // For undoDropProcedure: original procedure
	procedureSQL         string                      // For procedure undo actions
	materializedViewName string                      // For materialized view undo actions
	materializedViewDef  *MaterializedViewDef        // For undoDropMaterializedView: original view
	materializedViewSQL  string                      // For materialized view undo actions
	foreignTableName     string                      // For foreign table undo actions
	foreignTableDef      *ForeignTableDef            // For undoDropForeignTable: original foreign table
	rlsTableName         string                      // For RLS undo actions
	rlsPolicyName        string                      // For RLS policy undo actions
	rlsPolicy            *security.Policy            // For undoDropRLSPolicy: original policy
	rlsPolicies          []*security.Policy          // For undoDropTable: original table policies
	rlsTableWasEnabled   bool                        // For undoEnableRLSTable: previous table state
}

// catalogTxnState holds per-transaction state for multi-transaction support.
type catalogTxnState struct {
	// replCapturing: row-based replication records every tree write this
	// transaction makes (replOps, catalog_replication_rows.go).
	replCapturing bool
	replOps       []replOp
	// directWAL: a write applied to a tree before COMMIT logged a WAL record
	// under txnID (appendDirectWAL), which then needs its own commit record.
	directWAL bool
	txnID     uint64
	txnActive bool
	// treeReader: the transaction counts as a reader of the catalog's
	// trees in phase treePhase from BEGIN until putTxnState
	// (catalog_dropped_tree_pages.go).
	treeReader      bool
	treePhase       uint32
	dropsTrees      bool // undoLog may hold an entry with freesTrees
	undoLog         []undoEntry
	savepoints      []savepointEntry
	managerTxn      interface{}                   // *txn.Transaction when txnManager bridge is active
	pendingMem      []PendingWrite                // buffered DML for commit-time application; read through pendingLen/pendingAt/pendingFrom
	spill           *pendingSpill                 // writes at positions below spill.n, on disk (catalog_pending_spill.go)
	spillOff        bool                          // keys too long to spill: this transaction stays in memory
	pendingWriteMap map[string]*pendingTreeWrites // tree -> key -> latest write (catalog_pending_writes.go)
	readValues      map[txn.WriteKey]readSig      // key -> value at time of read (for MVCC validation)
	rowBuf          [8]interface{}                // reused per-transaction scratch buffer for INSERT
	valueDataBuf    []byte                        // reused per-transaction buffer for encoded row values
	pendingIdx      pendingIndexOverlay           // index entries of pendingWrites (catalog_pending_index.go)
	treeCache       map[string]btree.TreeStore    // cached tree references to avoid c.mu in commit
	pendingBytes    int64                         // approximate size of pendingWrites (see appendPendingWriteTs)
	// writeSchemaSeq is Catalog.schemaSeq at the first buffered write (valid
	// when hasWriteSchemaSeq); see schemaChangedSince.
	writeSchemaSeq    uint64
	hasWriteSchemaSeq bool
	// writtenTrees lists the trees the transaction has buffered writes to,
	// published atomically for other goroutines (pendingWritesToTableLocked):
	// pendingWrites itself is appended and cleared without c.mu. Cleared
	// when the transaction ends; a rolled-back savepoint leaves it longer.
	writtenTrees atomic.Pointer[[]string]
	// fkChildScans are the parent-side foreign key checks COMMIT repeats
	// when a child table was committed to meanwhile (catalog_fk_commit.go).
	fkChildScans []fkChildScan
	// readOrder lists readValues' keys in the order they were first read,
	// so ROLLBACK TO SAVEPOINT can tell reads made after the savepoint.
	readOrder []txn.WriteKey
	// readSnapshot, when set, is what the transaction's SELECTs read
	// (catalog_read_snapshot.go); released when the transaction ends.
	readSnapshot *ReadSnapshot
	// snapshotOnRead defers the read snapshot to the transaction's first
	// consistent read (REPEATABLE READ, catalog_read_view.go); ownDefs
	// names the tables whose definitions the transaction changed itself.
	snapshotOnRead bool
	ownDefs        map[string]bool
	// stmt marks the statement running (MarkStatement); rowLockSet holds
	// the keys of the row locks the transaction holds
	// (catalog_row_locks.go), released by putTxnState.
	stmt       statementMark
	rowLockSet map[string]struct{}
	// spaceLockCounts counts the exclusive row locks taken per lock space,
	// spaceLocks lists the spaces held whole (catalog_row_lock_escalation.go),
	// true when held exclusively; gapSpaces lists the lock spaces where the
	// transaction holds gap locks (catalog_gap_locks.go).
	spaceLockCounts map[string]int
	spaceLocks      map[string]bool
	gapSpaces       map[string]struct{}
	lockOwner       uint64 // row lock owner ID, assigned at the first lock
	// lockHolder: counted in directGate.holders (a database without a
	// WAL, catalog_direct_write_locks.go) until putTxnState.
	lockHolder bool
	// sharedLockSet holds the keys of the shared row locks (SELECT ... FOR
	// SHARE) the transaction holds; shareLocking is set while a FOR SHARE
	// statement locks its rows.
	sharedLockSet map[string]struct{}
	shareLocking  bool
	// gapTxn: every statement the transaction marks takes gap locks
	// (SetTransactionGapLocks: a REPEATABLE READ Tx of the embedded API).
	gapTxn bool
}

// getPendingWriteMap returns the pending-write map, building it lazily from
// the slice if it hasn't been materialised yet. This lets us skip map
// allocations for single-row autocommit transactions while still supporting
// read-your-writes.
func (ts *catalogTxnState) getPendingWriteMap() map[string]*pendingTreeWrites {
	if ts.pendingWriteMap == nil && ts.pendingLen() > 0 {
		rebuildPendingWriteMap(ts)
	}
	return ts.pendingWriteMap
}

// pendingWriteMapsFor returns the pending-write overlay maps for every tree
// of the table: the table's own tree for plain tables, plus each partition
// tree for partitioned tables (buffered partitioned writes are keyed by
// their partition tree name — refactor.md §1.16 Phase 3).
func (ts *catalogTxnState) pendingWriteMapsFor(table *TableDef) []*pendingTreeWrites {
	m := ts.getPendingWriteMap()
	if table.Partition == nil {
		if pm, ok := m[table.Name]; ok {
			return []*pendingTreeWrites{pm}
		}
		return nil
	}
	var maps []*pendingTreeWrites
	for _, tn := range table.getPartitionTreeNames() {
		if pm, ok := m[tn]; ok {
			maps = append(maps, pm)
		}
	}
	return maps
}

// pendingRowWrites yields the transaction's final write of each key of
// table. A partitioned table's key may be written in two partition trees
// (a keyless row, or one whose primary key leaves out the partitioning
// columns, moved by an UPDATE and maybe back): its write is then the live
// row, else a tombstone. Read in partition order, a later partition's
// tombstone deleted the row (COUNT(*) missed it).
func (ts *catalogTxnState) pendingRowWrites(table *TableDef) func(yield func(string, PendingWrite) bool) {
	maps := ts.pendingWriteMapsFor(table)
	return func(yield func(string, PendingWrite) bool) {
		if len(maps) == 1 {
			for k, pw := range maps[0].all() {
				if !yield(k, pw) {
					return
				}
			}
			return
		}
		final := map[string]PendingWrite{}
		for _, m := range maps {
			for k, pw := range m.all() {
				if cur, ok := final[k]; !ok || !storedRowLive(cur.Value, len(table.Columns)) {
					final[k] = pw
				}
			}
		}
		for k, pw := range final {
			if !yield(k, pw) {
				return
			}
		}
	}
}

// PendingWrite buffers a DML operation for commit-time application when the
// txn.Manager bridge is active. This avoids holding Catalog.mu during DML.
type PendingWrite struct {
	TreeName     string
	Key          string
	Value        []byte
	IndexUpdates []PendingIndexUpdate
	// readAbsent: the write's INSERT read the key absent, a read COMMIT
	// validates (validateWriteReads) as it validates readValues; kept
	// here, a read record cost ~250 bytes a row (absentReadOnWrite).
	readAbsent bool
	// read (hasRead): the signature of the row an UPDATE or DELETE read
	// before writing it, when the transaction had not read the key
	// before (readOnWrite). COMMIT validates it (validateWriteReads) as it
	// validates readValues; kept here, it spills with the write, while a
	// read record held ~140 bytes a row in memory until COMMIT.
	read    readSig
	hasRead bool
}

// PendingIndexUpdate buffers an index mutation for commit-time application.
type PendingIndexUpdate struct {
	IndexName string
	Key       string
	Value     []byte // nil for delete
	IsDelete  bool
	// Unique marks a UNIQUE index, whose key is the value alone: the
	// transaction locks it (lockRowForWrite) so a concurrent writer of the
	// same value waits. Other index keys end with the row key.
	Unique bool
}

// Catalog manages database schema metadata
type Catalog struct {
	// treeReclaim frees dropped tables' and indexes' pages once no reader
	// may hold their trees (catalog_dropped_tree_pages.go).
	treeReclaim treeReclaimer
	// replCapture makes transactions record their tree writes for
	// row-based replication (SetReplicationCapture); committedRepl holds
	// each goroutine's last committed record until the engine takes it.
	replCapture   atomic.Bool
	committedRepl sync.Map // goroutine key -> *committedReplication
	replSuspended sync.Map // goroutine key -> struct{} (SuspendReplicationCapture)
	replApplyTxn  atomic.Uint64
	replDurableMu sync.Mutex
	replDurable   func() error // WaitReplicatedDurable
	// serverReadOnly: @@read_only and @@super_read_only read 1 (a
	// replication slave, SetServerReadOnly).
	serverReadOnly    atomic.Bool
	statusProvider    atomic.Value                    // func() [][2]string, SetStatusProvider
	digestTables      atomic.Value                    // func(string) [][]interface{}, SetDigestTables
	accounts          atomic.Pointer[accountLister]   // mysql.user rows, SetAccountLister
	privileges        atomic.Pointer[privilegeLister] // information_schema privilege tables, SetPrivilegeLister
	foldingCollations atomic.Bool                     // some column has a case-insensitive collation (noteCollation)
	enumColumns       atomic.Bool                     // some column is an ENUM (noteCollation; EnumOrdinal)
	jsonColumns       atomic.Bool                     // some column is JSON (noteCollation; JSON comparisons of plain columns)
	timeColumns       atomic.Bool                     // some column is a TIME (noteCollation; TemporalComparand)
	yearColumns       atomic.Bool                     // some column is a YEAR (noteCollation; yearComparand)
	invisibleColumns  atomic.Bool                     // some column is INVISIBLE (noteCollation; catalog_invisible.go)
	literalsFold      atomic.Uint32                   // foldKind of the default collation: literal-only comparisons fold (ComparisonFold)
	defaultCollation  string                          // collation of tables created without one (SetDefaultCollation)
	databaseCollation atomic.Pointer[string]          // DatabaseCollation; read without c.mu
	serverCollation   atomic.Pointer[string]          // ServerCollation; read without c.mu
	schemaCollation   string                          // the database's own default collation (SetSchemaCollation)
	serverDefault     string                          // the server's table default (SetDefaultCollation)
	scratchPrefix     atomic.Pointer[string]          // scratch files of spilled transactions (SetScratchPrefix)
	secureFilePriv    atomic.Pointer[string]          // per-database @@secure_file_priv (SetSecureFilePriv)
	serverUUID        atomic.Pointer[string]          // per-database @@server_uuid from auto.cnf (SetServerUUID)
	eventCount        atomic.Int32                    // len(c.events); avoids RLock in idle event scheduler ticks
	mu                sync.RWMutex
	tree              btree.TreeStore
	tables            map[string]*TableDef
	foreignTables     map[string]*ForeignTableDef // Foreign table definitions
	indexes           map[string]*IndexDef
	// extraDatabaseNames lists other databases for SHOW DATABASES
	// (SetExtraDatabaseNames); a func() []string.
	extraDatabaseNames   atomic.Value
	indexTrees           map[string]btree.TreeStore // B+Trees for indexes
	pool                 *storage.BufferPool
	wal                  *storage.WAL
	tableTrees           map[string]btree.TreeStore                            // Each table has its own B+Tree
	fdwRegistry          *fdw.Registry                                         // FDW registry for foreign data wrappers
	views                map[string]*query.SelectStmt                          // Views store their SELECT query
	viewSQL              map[string]string                                     // Original CREATE VIEW SQL for persistence
	viewTemporary        map[string]bool                                       // Session-local views, not persisted
	viewCreated          map[string]int64                                      // creation time (Unix seconds) of each view, kept by CREATE OR REPLACE and ALTER VIEW
	triggers             map[string]*query.CreateTriggerStmt                   // Triggers store their definition
	triggerSQL           map[string]string                                     // Original CREATE TRIGGER SQL for persistence
	triggerCreated       map[string]int64                                      // creation time (Unix nanoseconds) of each trigger, by name
	triggerOrder         map[string]int64                                      // firing order key of each trigger, by name (triggerOrderKey)
	creationCharsets     map[string][2]string                                  // character_set_client and collation_connection a view ("view:"), trigger ("trg:") or routine ("proc:") was created under
	procedures           map[string]*query.CreateProcedureStmt                 // Procedures store their definition
	storedFunctions      atomic.Pointer[map[string]*query.CreateProcedureStmt] // functions among procedures, for evaluation (refreshStoredFunctions)
	procedureSQL         map[string]string                                     // Original CREATE PROCEDURE SQL for persistence
	routineCreated       map[string]int64                                      // creation time (Unix seconds) of each routine, by c.procedures key
	events               map[string]*EventDef                                  // scheduled events by lower-case name (catalog_events.go)
	materializedViews    map[string]*MaterializedViewDef                       // Materialized views
	materializedViewSQL  map[string]string                                     // Original CREATE MATERIALIZED VIEW SQL for persistence
	ftsIndexes           map[string]*FTSIndexDef                               // Full-text search indexes
	ftsPostings          sync.Map                                              // FTS index name -> *ftsPostingsCache (catalog_fts_postings.go)
	ftsPostingsBuilds    atomic.Int64                                          // scans building FTS postings (FTSPostingsBuilds)
	jsonIndexes          map[string]*JSONIndexDef                              // JSON indexes for fast JSON queries
	vectorIndexes        map[string]*VectorIndexDef                            // Vector (HNSW) indexes for similarity search
	stats                map[string]*StatsTableStats                           // Table statistics for ANALYZE
	cteResults           map[string]*cteResultSet                              // Legacy shared CTE results: nothing writes them now (WITH queries use localCTE); read as lookupCTEResult's fallback
	localCTE             cteOverlayStore                                       // Per-query (per-goroutine) CTE/derived-table result overlay
	localViews           viewOverlayStore                                      // Per-statement (per-goroutine) CTE views (catalog_query_local.go)
	maxPendingWriteBytes int64                                                 // per-transaction pending-write limit; <= 0 = unlimited (SetMaxTransactionWriteBytes)
	maxIntermediateRows  int64                                                 // atomic; rows one join step may materialize (0 = unlimited)
	selectScans          atomic.Int64                                          // Select_scan: SELECTs that read their first table in full
	coveringScans        atomic.Int64                                          // Covering index-only scans (zero primary table reads)
	ftsIndexPrunes       atomic.Int64                                          // MATCH ... AGAINST queries pruned by live FTS postings index
	partitionPrunes      atomic.Int64                                          // queries/DML scans where partition pruning eliminated >= 1 partition
	selectFullJoins      atomic.Int64                                          // Select_full_join: joins that read a base table in full
	forUpdateFullScans   atomic.Int64                                          // FOR UPDATE row locking that read its table in full
	nestedJoinPairs      atomic.Int64                                          // row pairs nested-loop joins evaluated an ON for
	windowFrameRows      atomic.Int64                                          // frame rows framed window aggregates visited
	inListSetsBuilt      atomic.Int64                                          // IN list value sets built (EvalInList)
	adhocIndexesBuilt    atomic.Int64                                          // statement indexes built (adhocIndexKeys)
	subqueryCaches       sync.Map                                              // goroutine ID -> *subqueryCache (catalog_subquery_cache.go)
	outerSources         sync.Map                                              // goroutine ID -> *[]string, running SELECTs' visible sources (catalog_qualified_outer.go)
	queryCtx             queryCtxStore                                         // Per-query (per-goroutine) cancellation context; see catalog_query_cancel.go
	fkChecksOff          fkChecksOffStore                                      // Goroutines with FOREIGN_KEY_CHECKS=0; see DisableForeignKeyChecks
	replaceEvictions     sync.Map                                              // goroutine ID -> *int64 rows a running REPLACE removed; see countReplaceEvictions
	zeroAutoIncKept      fkChecksOffStore                                      // Goroutines with NO_AUTO_VALUE_ON_ZERO; see KeepZeroAutoIncrement
	schemaName           schemaNameStore                                       // Session database names and table filters; see BindSchemaView
	keyCounter           int64                                                 // For generating unique keys
	undoLog              []undoEntry                                           // Undo log for transaction rollback (legacy)
	txnManager           interface{}                                           // *txn.Manager bridge for MVCC multi-writer (nil = legacy single-writer mode)
	enableBufferedWrites bool                                                  // Enable buffered DML (MVCC multi-writer mode; enabled unconditionally at database init)
	savepoints           []savepointEntry                                      // Stack of savepoints (legacy)
	rlsManager           *security.Manager                                     // Row-level security manager
	enableRLS            bool                                                  // Enable row-level security
	rlsPolicies          map[string]*security.Policy                           // RLS policies: key = "table:policyName"
	queryCache           atomic.Pointer[cache.Cache]                           // Query result cache (owned by pkg/cache); atomic: Close() disables it while in-flight statements read it
	rlsCtx               context.Context                                       // Legacy fallback field for direct test mutation
	defaultRLSCtx        atomic.Pointer[rlsCtxBox]                             // Persistent RLS context set via SetRLSContext (lock-free)
	scopedRLSCtx         sync.Map                                              // Goroutine-scoped RLS context (int64 goid -> context.Context) so SelectWithContext runs under RLock
	lastReturningRows    [][]interface{}                                       // Last RETURNING clause results
	lastReturningColumns []string                                              // Column names for RETURNING results
	returningMu          sync.Mutex                                            // protects lastReturningRows/lastReturningColumns

	// autocommitWriteMu serializes autocommit (no explicit transaction) UPDATE
	// and DELETE statements so a single statement's read-modify-write — e.g.
	// `UPDATE t SET n = n + 1` — is atomic.
	//
	// Why this is needed: Catalog.Update/Delete hold only c.mu.RLock() for the
	// whole statement, so without this two concurrent updaters both read n=5
	// and both write n=6, silently losing an increment. Inside an explicit
	// transaction the txn machinery detects the write-write conflict at COMMIT
	// and aborts a writer instead, so this lock is skipped there.
	//
	// Lock ordering: always acquired BEFORE c.mu and only by the public
	// Update/Delete entrypoints. Triggers re-enter via the internal
	// updateLocked/deleteLocked helpers, which never take this lock, so nested
	// trigger DML cannot self-deadlock.
	autocommitWriteMu sync.Mutex

	// directGate keeps direct autocommit writes (no WAL) from passing row
	// locks other transactions hold (catalog_direct_write_locks.go).
	directGate directWriteGate

	// forUpdateMu keeps writes out of a SELECT ... FOR UPDATE statement.
	// FOR UPDATE records its read set in a pass separate from the scan that
	// produces the returned rows; a write landing between the two let it
	// record a newer value than the one it returned, so commit validation
	// passed and the transaction overwrote that write (a lost update). The
	// statement holds this lock exclusively; writers hold it shared — the
	// direct autocommit write path for the whole statement, CommitTransaction
	// while it validates and applies — so they still run in parallel with
	// each other and with plain SELECTs.
	//
	// Lock ordering: autocommitWriteMu -> forUpdateMu -> c.mu -> commitMu
	// shards (a commit takes forUpdateMu shared first and holds no c.mu
	// with its commit locks; VACUUM, CHECK TABLE and REINDEX take commit
	// locks under c.mu). Internal reads inside a write (subqueries, triggers) use the
	// *Locked helpers, never Select, so a writer never re-enters it.
	forUpdateMu sync.RWMutex

	// ddlMu serializes DDL statements that exclude writes, and ddlMarks
	// names the tables a long DDL is changing (catalog_ddl_marks.go):
	// such a DDL no longer holds forUpdateMu for its whole run.
	ddlMu    sync.Mutex
	ddlMarks ddlMarkSet

	// schemaSeq numbers schema changes that buffered writes depend on
	// (CREATE INDEX, column layout changes); schemaChangedAt maps a
	// lower-case table name to the number of its latest one. A
	// transaction's buffered writes carry rows in the column layout and the
	// index updates of the indexes of the time they were buffered: committed
	// after such a change, a row was stored in the old layout (DROP COLUMN
	// shifted its values into the wrong columns) or an index missed it.
	// Such a COMMIT fails with a conflict instead (schemaChangedSince). The
	// changing DDL holds forUpdateMu exclusively, so it cannot interleave
	// with a commit's check and apply or with a DML statement.
	schemaSeq       atomic.Uint64
	schemaChangedAt sync.Map
	// tableDefinedAt maps a lower-case table name to the schemaSeq of the
	// last change of its definition (CREATE, TRUNCATE, column and index
	// DDL), which transaction read snapshots taken before it cannot read
	// (MySQL's 1412, catalog_read_view.go).
	tableDefinedAt sync.Map

	// applyGuards maps a lower-case table name to its *applyGuard
	// (catalog_apply_guard.go): statement-level read consistency.
	applyGuards sync.Map
	// atomicScans maps a goroutine ID to its *atomicScanState while its
	// read runs in atomic-scan mode (catalog_atomic_scan.go).
	atomicScans sync.Map

	// Dead tuple tracking for AutoVacuum
	deadTuples map[string]int64 // table name -> count of soft-deleted rows
	liveTuples map[string]int64 // table name -> count of live rows
	vacuumMu   sync.RWMutex     // protects deadTuples and liveTuples

	// Schema versioning and cache for lock-free metadata lookups.
	// schemaVersion increments on every DDL; schemaCache stores TableDefs
	// keyed by lower-case table name. Cache entries are invalidated when
	// schemaVersion changes, so stale reads are impossible.
	schemaVersion atomic.Uint64
	schemaCache   map[string]*TableDef
	schemaCacheMu sync.RWMutex

	// Parallel execution options
	parallelWorkers   int // 0 = disabled
	parallelThreshold int // min rows to trigger parallel

	// parked holds transactions detached from every goroutine (XA after
	// PREPARE, catalog_txn_park.go).
	parked parkedTxns

	// goroutineTxnShards maps goroutine ID -> txn state using 16 independently
	// locked shards. This eliminates the single-RWMutex bottleneck under high
	// concurrency while avoiding sync.Map's per-operation allocations.
	goroutineTxnShards [16]struct {
		mu sync.RWMutex
		m  map[uint64]*catalogTxnState
	}

	// commitMu shards the commit critical section by (table,key) hash so that
	// transactions touching disjoint rows can validate and write in parallel.
	commitMu [256]sync.Mutex
	// rowLocks holds transactions' row locks (catalog_row_locks.go).
	rowLocks rowLockTable

	// txnStatePool recycles per-transaction state structs to reduce GC pressure
	// from high-frequency Begin/Commit cycles.
	txnStatePool sync.Pool

	// queryOptimizer is a lazily-initialized, catalog-wide optimizer instance.
	// The optimizer is stateless today (its stats maps are never populated via
	// this path), so a single shared instance avoids three map allocations per
	// SELECT.
	queryOptimizerOnce sync.Once
	queryOptimizer     *query.QueryOptimizer

	// cacheEpoch increments on every query-cache invalidation. The cached
	// SELECT path releases cat.mu during the scan, so a write can commit and
	// invalidate the cache between scan and queryCache.Set; comparing the
	// epoch captured at query start against the current value before Set
	// prevents re-inserting stale rows.
	cacheEpoch atomic.Uint64
}

// getQueryOptimizer returns the catalog-wide query optimizer, creating it on
// first use. Safe for concurrent callers.
func (c *Catalog) getQueryOptimizer() *query.QueryOptimizer {
	c.queryOptimizerOnce.Do(func() {
		c.queryOptimizer = query.NewQueryOptimizer()
	})
	return c.queryOptimizer
}

func (c *Catalog) commitLockIdx(treeName string, key string) int {
	// FNV-1a hash: much better distribution than polynomial hash for
	// sequential zero-padded keys, eliminating commitMu shard collisions.
	h := uint32(2166136261)
	for i := 0; i < len(treeName); i++ {
		h ^= uint32(treeName[i])
		h *= 16777619
	}
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int(h) % len(c.commitMu)
}

// savepointEntry records a named savepoint with its undo log position
type savepointEntry struct {
	name            string
	undoPos         int // Position in undoLog at time of savepoint creation
	pendingWritePos int // Position in pendingWrites at time of savepoint creation (buffered mode)
	readPos         int // Position in the transaction's readOrder at savepoint creation
	// idle: the transaction had no read view, writes, reads or row locks
	// yet. Rolling back to such a savepoint ends a read view taken since
	// (the next consistent read takes a new one), as MySQL rolls back
	// InnoDB's whole transaction when InnoDB joined it after the
	// savepoint.
	idle bool
}

// cteResultSet holds pre-computed results for recursive CTEs
type cteResultSet struct {
	columns    []string
	rows       [][]interface{}
	collations []string // per column, from resultCollations; nil = none
}

// Query cache uses *cache.Cache from pkg/cache; see catalog_txn.go for EnableQueryCache/DisableQueryCache.

// New creates a new Catalog backed by the given tree store, buffer pool, and WAL.
func New(tree btree.TreeStore, pool *storage.BufferPool, wal *storage.WAL) *Catalog {
	c := &Catalog{
		tree:                tree,
		tables:              make(map[string]*TableDef),
		foreignTables:       make(map[string]*ForeignTableDef),
		indexes:             make(map[string]*IndexDef),
		indexTrees:          make(map[string]btree.TreeStore),
		pool:                pool,
		wal:                 wal,
		tableTrees:          make(map[string]btree.TreeStore),
		fdwRegistry:         fdw.NewRegistry(),
		views:               make(map[string]*query.SelectStmt),
		viewSQL:             make(map[string]string),
		viewTemporary:       make(map[string]bool),
		triggers:            make(map[string]*query.CreateTriggerStmt),
		triggerSQL:          make(map[string]string),
		procedures:          make(map[string]*query.CreateProcedureStmt),
		procedureSQL:        make(map[string]string),
		materializedViews:   make(map[string]*MaterializedViewDef),
		materializedViewSQL: make(map[string]string),
		ftsIndexes:          make(map[string]*FTSIndexDef),
		jsonIndexes:         make(map[string]*JSONIndexDef),
		vectorIndexes:       make(map[string]*VectorIndexDef),
		stats:               make(map[string]*StatsTableStats),
		rlsPolicies:         make(map[string]*security.Policy),
		keyCounter:          0,
		deadTuples:          make(map[string]int64),
		liveTuples:          make(map[string]int64),
	}
	for i := range c.goroutineTxnShards {
		c.goroutineTxnShards[i].m = make(map[uint64]*catalogTxnState)
	}
	return c
}

func (c *Catalog) SetWAL(wal *storage.WAL) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wal = wal
}

// SetParallelOptions configures parallel query execution.
func (c *Catalog) SetParallelOptions(workers, threshold int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.parallelWorkers = workers
	c.parallelThreshold = threshold
}

// ensureVacuumMaps lazily initializes dead/live tuple tracking maps.
// This allows tests that construct Catalog directly (not via New) to work.
func (c *Catalog) ensureVacuumMaps() {
	if c.deadTuples == nil {
		c.deadTuples = make(map[string]int64)
	}
	if c.liveTuples == nil {
		c.liveTuples = make(map[string]int64)
	}
}

// tryViewSelect attempts to resolve the query against a view. Returns handled=true
// if the FROM clause references a view and the query was fully resolved.
// When the view result is materialized for later JOIN resolution (handled=false
// with a non-nil cleanup), the caller must invoke cleanup once the query
// finishes to release the per-query result registration.
// hasViewStar reports whether a select list has a star standing for the
// view in from: unqualified, or qualified by its name or alias.
func hasViewStar(cols []query.Expression, from *query.TableRef) bool {
	for _, col := range cols {
		if star, ok := col.(*query.StarExpr); ok && (star.Table == "" ||
			(from != nil && (strings.EqualFold(star.Table, from.Name) || strings.EqualFold(star.Table, from.Alias)))) {
			return true
		}
	}
	return false
}

// whole: stmt is a whole statement (coveringScanOrder).
func (cat *Catalog) tryViewSelect(stmt *query.SelectStmt, args []interface{}, whole bool) (bool, []string, [][]interface{}, func(), error) {
	view, viewErr := cat.getViewLocked(stmt.From.Name)
	if viewErr != nil {
		return false, nil, nil, nil, nil
	}
	// Without the view's ORDER BY when the outer query ignores it, as
	// MySQL does (catalog_derived_order.go); the view may then merge. A
	// copy: views are shared.
	origView := view
	view = viewWithoutIgnoredOrder(stmt, view)

	// A view that carries its own ORDER BY / LIMIT / OFFSET must be evaluated as
	// a derived table (the "complex" path), not inlined: the merge path copies
	// only the OUTER query's ORDER BY/LIMIT, so inlining would silently drop the
	// view's own ordering and row limit (e.g. CREATE VIEW top3 AS ... ORDER BY x
	// DESC LIMIT 3 would return every row).
	//
	// A view joined to other tables is not inlined either: merging its WHERE
	// and joins into the outer query re-scopes its unqualified columns, so
	// `CREATE VIEW v AS SELECT owner FROM acc WHERE bal > 10` joined to acc
	// failed with "ambiguous column name: bal".
	viewIsComplex := view.Distinct || len(view.GroupBy) > 0 || view.Having != nil ||
		view.From == nil || len(view.OrderBy) > 0 || view.Limit != nil || view.Offset != nil ||
		len(stmt.Joins) > 0
	if !viewIsComplex {
		for _, col := range view.Columns {
			actual := col
			if ae, ok := col.(*query.AliasExpr); ok {
				_ = ae
				viewIsComplex = true
				break
			}
			if fc, ok := actual.(*query.FunctionCall); ok {
				if strings.EqualFold(fc.Name, "COUNT") || strings.EqualFold(fc.Name, "SUM") || strings.EqualFold(fc.Name, "AVG") || strings.EqualFold(fc.Name, "MIN") || strings.EqualFold(fc.Name, "MAX") || strings.EqualFold(fc.Name, "GROUP_CONCAT") {
					viewIsComplex = true
					break
				}
			}
		}
	}

	// A view hides its table's other columns: an outer reference to one
	// is evaluated over the view's result instead, which fails it with
	// 1054 as MySQL does (inlined, it read the table's column).
	if !viewIsComplex && outerReadsHiddenViewColumn(stmt, view) {
		viewIsComplex = true
	}

	// A view over a join is inlined only when its outer references can be
	// rewritten to the view's own column expressions: an unqualified `id`
	// in the outer WHERE or ORDER BY is ambiguous in the view's join (both
	// tables have one) and failed with "ambiguous column name".
	var viewRefs map[string]query.Expression
	if !viewIsComplex && len(view.Joins) > 0 {
		var ok bool
		if viewRefs, ok = viewColumnExprs(view); !ok || statementHasSubquery(stmt) {
			viewIsComplex = true
		}
	}

	if viewIsComplex {
		if len(stmt.Joins) == 0 {
			viewColls := cat.resultCollations(view)
			cols, rows, handled, innerErr, err := cat.streamOuterQuery(stmt, args, viewColls, nil, false, func(fn batchFunc) error {
				return cat.eachSelectBatch(view, args, fn)
			})
			if innerErr != nil {
				return true, nil, nil, nil, innerErr
			}
			if handled {
				return true, cols, rows, nil, err
			}
		}
		viewCols, viewRows, err := cat.selectBlock(view, args)
		if err != nil {
			return true, nil, nil, nil, err
		}
		viewColls := cat.resultCollations(view)
		if len(stmt.Joins) == 0 {
			cols, rows, err := cat.applyOuterQuery(stmt, viewCols, viewRows, args, viewColls)
			return true, cols, rows, nil, err
		}
		// View + JOIN: register the materialized view result in the per-query
		// overlay so the JOIN execution can resolve it by name. This must NOT
		// touch the shared cteResults map — that races under the read lock and
		// leaks results across concurrent queries using the same view.
		cleanup := cat.setLocalCTEResult(stmt.From.Name, &cteResultSet{columns: viewCols, rows: viewRows, collations: viewColls})
		return false, nil, nil, cleanup, nil
	}

	// The outer query reads a view (or a CTE) whose columns are the
	// inlined table's: a bare window key naming a select alias and a view
	// column reads the alias, as over a derived table
	// (catalog_window_alias_keys.go). Done before the merge, which reads
	// the view's table as a base table.
	stmt = windowKeysReadAliases(stmt, cat.viewColumnNamed(view))

	var mergedJoins []*query.JoinClause
	mergedJoins = append(mergedJoins, view.Joins...)
	mergedJoins = append(mergedJoins, stmt.Joins...)
	mergedFrom := &query.TableRef{Name: view.From.Name, Alias: view.From.Alias, Subquery: view.From.Subquery, SubqueryStmt: view.From.SubqueryStmt}
	if stmt.From.Alias != "" {
		mergedFrom.Alias = stmt.From.Alias
	} else if mergedFrom.Alias == "" {
		mergedFrom.Alias = stmt.From.Name
	}
	mergedStmt := &query.SelectStmt{
		Distinct: stmt.Distinct,
		Columns:  stmt.Columns,
		From:     mergedFrom,
		Joins:    mergedJoins,
		GroupBy:  stmt.GroupBy,
		Having:   stmt.Having,
		OrderBy:  stmt.OrderBy,
		Limit:    stmt.Limit,
		Offset:   stmt.Offset,
		// The merged query locks the view's rows (FOR UPDATE/SHARE of
		// the outer query, or of a SERIALIZABLE read's every block).
		Locking: stmt.Locking,
	}
	if mergedStmt.Locking == nil {
		mergedStmt.Locking = view.Locking
	}
	// The view's own table takes the outer name as its alias: references
	// the view makes by its table's name (MySQL's canonical view text
	// qualifies every column, `v1`.`id`) are renamed with it, or a view
	// over a view failed with "column not found: v1.id".
	viewWhere, viewColumns := view.Where, view.Columns
	if len(view.Joins) == 0 && view.From.Alias == "" && !strings.EqualFold(mergedFrom.Alias, view.From.Name) {
		viewWhere = requalifyExpr(view.Where, view.From.Name, mergedFrom.Alias)
		viewColumns = make([]query.Expression, len(view.Columns))
		for i, col := range view.Columns {
			viewColumns[i] = requalifyExpr(col, view.From.Name, mergedFrom.Alias)
		}
	}
	if viewWhere != nil && stmt.Where != nil {
		mergedStmt.Where = &query.BinaryExpr{
			Left:     viewWhere,
			Operator: query.TokenAnd,
			Right:    stmt.Where,
		}
	} else if viewWhere != nil {
		mergedStmt.Where = viewWhere
	} else {
		mergedStmt.Where = stmt.Where
	}
	// A star (of the view, or unqualified) stands for the view's columns,
	// in place: `SELECT v.*, 5 FROM v` keeps its 5. A leading star used to
	// replace the whole select list, which dropped every other item.
	if hasViewStar(stmt.Columns, stmt.From) {
		cols := make([]query.Expression, 0, len(stmt.Columns)+len(view.Columns))
		for _, col := range stmt.Columns {
			if star, ok := col.(*query.StarExpr); ok && (star.Table == "" ||
				strings.EqualFold(star.Table, stmt.From.Name) || strings.EqualFold(star.Table, stmt.From.Alias)) {
				cols = append(cols, viewColumns...)
				continue
			}
			cols = append(cols, col)
		}
		mergedStmt.Columns = cols
	}
	if viewRefs != nil {
		// The outer references are rewritten to the view's expressions, so
		// the view's tables keep their own aliases (i.id must still name
		// the view's i, not the outer query's alias of the view).
		mergedFrom.Alias = view.From.Alias
		if mergedFrom.Alias == "" {
			mergedFrom.Alias = view.From.Name
		}
		qualifiers := []string{stmt.From.Name, stmt.From.Alias}
		mergedStmt.Columns = rewriteViewRefsList(mergedStmt.Columns, viewRefs, qualifiers, true)
		mergedStmt.Where = rewriteViewRefs(stmt.Where, viewRefs, qualifiers)
		if view.Where != nil {
			if mergedStmt.Where != nil {
				mergedStmt.Where = &query.BinaryExpr{Left: view.Where, Operator: query.TokenAnd, Right: mergedStmt.Where}
			} else {
				mergedStmt.Where = view.Where
			}
		}
		mergedStmt.GroupBy = rewriteViewRefsList(stmt.GroupBy, viewRefs, qualifiers, false)
		mergedStmt.Having = rewriteViewRefs(stmt.Having, viewRefs, qualifiers)
		if len(stmt.OrderBy) > 0 {
			mergedStmt.OrderBy = make([]*query.OrderByExpr, len(stmt.OrderBy))
			for i, ob := range stmt.OrderBy {
				cp := *ob
				cp.Expr = rewriteViewRefs(ob.Expr, viewRefs, qualifiers)
				mergedStmt.OrderBy[i] = &cp
			}
		}
	}
	if whole {
		// The merged statement stands for the whole statement: MySQL
		// merges the view and reads its table through a covering index
		// in its order (catalog_covering_order.go).
		defer markWholeStatement(mergedStmt)()
	}
	if len(origView.OrderBy) > 0 && len(view.OrderBy) == 0 {
		// The view's dropped ORDER BY columns still count as read
		// (blockExtraReads).
		defer noteBlockExtraReads(mergedStmt, orderByColumnNames(origView.OrderBy))()
	}
	cols, rows, err := cat.selectLocked(mergedStmt, args)
	return true, cols, rows, nil, err
}

// outerReadsHiddenViewColumn reports whether stmt, reading view, names a
// column (unqualified, or qualified by the view's name or alias) that is
// none of the view's columns nor a select alias of stmt.
func outerReadsHiddenViewColumn(stmt, view *query.SelectStmt) bool {
	names := make(map[string]bool, len(view.Columns))
	for _, col := range view.Columns {
		switch x := col.(type) {
		case *query.Identifier:
			names[strings.ToLower(x.Name)] = true
		case *query.QualifiedIdentifier:
			names[strings.ToLower(x.Column)] = true
		case *query.AliasExpr:
			names[strings.ToLower(x.Alias)] = true
		default:
			return false // a star or an unnamed expression: not checked here
		}
	}
	aliases := map[string]bool{}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			aliases[strings.ToLower(a.Alias)] = true
		}
	}
	hidden := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if hidden {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
				return // a subquery's names are resolved in its own scope first
			case *query.Identifier:
				n := strings.ToLower(x.Name)
				hidden = !names[n] && !aliases[n] && !strings.HasPrefix(n, "@")
				return
			case *query.QualifiedIdentifier:
				if strings.EqualFold(x.Table, stmt.From.Name) || stmt.From.Alias != "" && strings.EqualFold(x.Table, stmt.From.Alias) {
					hidden = !names[strings.ToLower(x.Column)]
				}
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	for _, col := range stmt.Columns {
		walk(reflect.ValueOf(&col).Elem())
	}
	walk(reflect.ValueOf(&stmt.Where).Elem())
	walk(reflect.ValueOf(&stmt.Having).Elem())
	for i := range stmt.GroupBy {
		walk(reflect.ValueOf(&stmt.GroupBy[i]).Elem())
	}
	for _, ob := range stmt.OrderBy {
		walk(reflect.ValueOf(&ob.Expr).Elem())
	}
	return hidden
}

// expressionType is the reflect type of query.Expression, for rewrites
// that replace nodes in Expression slots.
var expressionType = reflect.TypeOf((*query.Expression)(nil)).Elem()

// viewColumnExprs maps each column name of a view to its select
// expression, when every column is a plain (qualified) column reference;
// ok is false otherwise.
func viewColumnExprs(view *query.SelectStmt) (map[string]query.Expression, bool) {
	out := make(map[string]query.Expression, len(view.Columns))
	for _, col := range view.Columns {
		switch x := col.(type) {
		case *query.Identifier:
			out[strings.ToLower(x.Name)] = x
		case *query.QualifiedIdentifier:
			out[strings.ToLower(x.Column)] = x
		default:
			return nil, false
		}
	}
	return out, true
}

// statementHasSubquery reports whether stmt's expressions hold a subquery.
func statementHasSubquery(stmt *query.SelectStmt) bool {
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch v.Interface().(type) {
			case *query.SubqueryExpr, *query.ExistsExpr:
				found = true
				return
			case *query.InExpr:
				if v.Interface().(*query.InExpr).Subquery != nil {
					found = true
					return
				}
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	for _, e := range stmt.Columns {
		walk(reflect.ValueOf(&e).Elem())
	}
	for _, e := range []query.Expression{stmt.Where, stmt.Having} {
		walk(reflect.ValueOf(&e).Elem())
	}
	for _, e := range stmt.GroupBy {
		walk(reflect.ValueOf(&e).Elem())
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			walk(reflect.ValueOf(&ob.Expr).Elem())
		}
	}
	return found
}

// rewriteViewRefsList rewrites a list of expressions; keepNames wraps a
// rewritten bare column in an alias, so a result column keeps the name
// the outer query used.
func rewriteViewRefsList(list []query.Expression, refs map[string]query.Expression, qualifiers []string, keepNames bool) []query.Expression {
	if list == nil {
		return nil
	}
	out := make([]query.Expression, len(list))
	for i, e := range list {
		out[i] = rewriteViewRefs(e, refs, qualifiers)
		if !keepNames || out[i] == e {
			continue
		}
		switch x := e.(type) {
		case *query.Identifier:
			out[i] = &query.AliasExpr{Expr: out[i], Alias: x.Name}
		case *query.QualifiedIdentifier:
			out[i] = &query.AliasExpr{Expr: out[i], Alias: x.Column}
		}
	}
	return out
}

// requalifyExpr returns a copy of e whose column references qualified by
// from are qualified by to instead.
func requalifyExpr(e query.Expression, from, to string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			if q, ok := v.Interface().(*query.QualifiedIdentifier); ok {
				if strings.EqualFold(q.Table, from) && v.CanSet() && v.Type() == expressionType {
					v.Set(reflect.ValueOf(&query.QualifiedIdentifier{Table: to, Column: q.Column}))
				}
				return
			}
			walk(v.Elem())
		case reflect.Pointer:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(&holder).Elem())
	return holder.E
}

// rewriteViewRefs returns a copy of e in which references to the view's
// columns - unqualified, or qualified by the view's name or alias - are
// the view's column expressions.
func rewriteViewRefs(e query.Expression, refs map[string]query.Expression, qualifiers []string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.Identifier:
				if r, ok := refs[strings.ToLower(x.Name)]; ok && v.CanSet() && v.Type() == expressionType {
					v.Set(reflect.ValueOf(query.CloneExpression(r)))
				}
				return
			case *query.QualifiedIdentifier:
				for _, q := range qualifiers {
					if q != "" && strings.EqualFold(q, x.Table) {
						if r, ok := refs[strings.ToLower(x.Column)]; ok && v.CanSet() && v.Type() == expressionType {
							v.Set(reflect.ValueOf(query.CloneExpression(r)))
						}
						return
					}
				}
				return
			}
			walk(v.Elem())
		case reflect.Pointer:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(&holder).Elem())
	return holder.E
}

// resolveFromTable resolves the FROM clause table name to a TableDef by
// checking the catalog table registry, CTE results, and materialized views.
// When the resolution materializes a result set for the current query
// (materialized views), the returned cleanup func is non-nil and must be
// called once the query finishes.
func (cat *Catalog) resolveFromTable(name string) (*TableDef, func(), error) {
	// A CTE or derived table of the query shadows a table of the same name,
	// and the row loaders already read it first: resolving the table first
	// matched result columns against the table's columns while the rows came
	// from the derived table (FROM (SELECT ...) k with a table k: columns
	// dropped or read from the wrong position).
	if cteRes, ok := cat.lookupCTEResult(name); ok {
		table := &TableDef{Name: name, Columns: columnsWithCollations(cteRes.columns, cteRes.collations)}
		return table, nil, nil
	}
	table, err := cat.getTableLocked(name)
	if err == nil {
		return table, nil, nil
	}

	// Check for materialized view
	if mv, mvErr := cat.getMaterializedViewLocked(name); mvErr == nil {
		table = &TableDef{Name: name}
		table.Columns = materializedViewColumnDefs(mv)
		// Register as a per-query result so downstream scan/JOIN helpers can
		// resolve the materialized view's rows by name. Stored in the
		// goroutine-local overlay (not the shared cteResults map, which would
		// race under the read lock).
		cols := materializedViewColumnNames(mv)
		_, rows := materializedViewColumnsAndRows(mv)
		cleanup := cat.setLocalCTEResult(name, &cteResultSet{columns: cols, rows: rows})
		return table, cleanup, nil
	}

	return nil, nil, fmt.Errorf("table '%s' not found", name)
}

// selectLocked executes a SELECT while assuming cat.mu is already held.
// It never releases the lock; for the outermost Select path that may unlock
// during the scan, use selectLockedInternal directly.
func (cat *Catalog) selectLocked(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	return cat.selectLockedInternal(stmt, args, false)
}

// selectUnlocked performs the table scan and post-processing for a SELECT.
// The catalog read lock may be released during the scan to allow concurrent
// writes. The caller is responsible for ensuring recursive calls (subqueries,
// JOIN resolution, views) do not unlock mid-execution.
//
// The canUnlock flag tells selectUnlocked whether the lock was released before
// entry. When canUnlock is false the lock is already held by the caller and
// must NOT be re-acquired. When canUnlock is true the lock was released and
// this function re-acquires it as needed per the postProcessUnlocked state.
//
// Lock contract on entry/exit (when canUnlock=true):
//   - scan error: lock is reacquired before return
//   - postProcessUnlocked=false (RLS enabled): lock held during post-process, held on exit
//   - postProcessUnlocked=true (RLS disabled): lock released during post-process, reacquired before exit
//
// When canUnlock=false, the lock is never touched by this function.
func (cat *Catalog) selectUnlocked(snap TableSnapshot, stmt *query.SelectStmt, args []interface{}, collectFullRows bool, queryTime time.Time, trees []btree.TreeStore, mvRows [][]interface{}, isMV bool, parallelWorkers int, parallelThreshold int, returnColumns []string, hiddenOrderByCols int, hasWindowFuncs bool, canUnlock bool) ([]string, [][]interface{}, error) {
	rows, windowFullRows, scanErr := cat.scanTableRowsWithSnapshot(snap, stmt, args, collectFullRows, queryTime, trees, mvRows, isMV, parallelWorkers, parallelThreshold)
	if scanErr != nil {
		if canUnlock {
			cat.mu.RLock()
		}
		return returnColumns, nil, scanErr
	}

	postProcessUnlocked := cat.canApplySelectPostProcessUnlocked()
	if canUnlock && !postProcessUnlocked {
		cat.mu.RLock()
	}

	returnColumns, rows = cat.applySelectPostProcess(applySelectPostProcessParams{
		rows:              rows,
		selectCols:        snap.Columns,
		stmt:              stmt,
		args:              args,
		returnColumns:     returnColumns,
		hiddenOrderByCols: hiddenOrderByCols,
		hasWindowFuncs:    hasWindowFuncs,
		windowFullRows:    windowFullRows,
		table:             snap.Def,
		backwardTies:      snap.BackwardTies,
		filesort:          snap.filesort,
	})

	if canUnlock && postProcessUnlocked {
		cat.mu.RLock()
	}
	if rows == nil && returnColumns != nil {
		return returnColumns, nil, nil
	}

	return returnColumns, rows, nil
}

// selectLockedInternal is the core SELECT implementation. When canReleaseLock is
// true and the statement has no subqueries, the catalog read lock is released
// during the heavy table scan so concurrent writes can proceed. Recursive calls
// (subqueries, JOIN resolution, views) must pass canReleaseLock=false.
func (cat *Catalog) selectLockedInternal(stmt *query.SelectStmt, args []interface{}, canReleaseLock bool) ([]string, [][]interface{}, error) {
	// The sink bound for this statement (catalog_row_stream.go), looked up
	// before the rewrites below copy it.
	// A nested statement (canReleaseLock false) finds a sink bound for it
	// too: the catalog's own consumers (a derived UNION's right side,
	// catalog_union_stream.go), which scan with the lock held.
	sink := cat.boundRowSink(stmt)
	// whole: the statement a client sent, or one standing for it (a merged
	// view), whose rows follow a covering index's order. An INSERT ...
	// SELECT source is one too (MySQL inserts its rows in that order): the
	// ORDER BY standing for the order keeps it from streaming, and its rows
	// are inserted at the end (streamInsertSelect).
	whole := canReleaseLock || isWholeStatement(stmt)
	// SELECT aliases read by nested queries (catalog_nested_alias_refs.go).
	if replaced, err := cat.substituteNestedAliasRefs(stmt); err != nil {
		return nil, nil, err
	} else {
		stmt = replaced
	}
	// The source a qualified reference of a nested query may name to read
	// this statement's row (catalog_qualified_outer.go).
	defer cat.pushOuterSource(stmt)()
	// Derived queries whose ORDER BY this block ignores, as MySQL does
	// (catalog_derived_order.go).
	defer cat.markIgnoredDerivedOrders(stmt)()
	// Names nested subqueries read from an outer scope are resolved before
	// any rewrite or shortcut reads rows (catalog_outer_ambiguity.go).
	if err := cat.checkNestedOuterAmbiguity(stmt); err != nil {
		return nil, nil, err
	}
	if canReleaseLock {
		// The whole statement: a qualifier no scope has is 1054
		// (catalog_unknown_qualifier.go).
		if err := checkUnknownQualifiers(stmt); err != nil {
			return nil, nil, err
		}
		// A HAVING column outside the SELECT and GROUP BY lists is 1054
		// (catalog_having_names.go).
		if err := cat.checkHavingNames(stmt); err != nil {
			return nil, nil, err
		}
		// Comparisons of collations MySQL cannot aggregate are 1267
		// (catalog_collation_mix.go); nested statements see outer
		// references as literals, so only the whole one is checked.
		if err := cat.checkCollationMix(stmt); err != nil {
			return nil, nil, err
		}
		// A regular expression call MySQL resolves but never runs is
		// still 3995 (catalog_regexp_resolve_check.go).
		if err := cat.checkConstantRegexpCharsets(stmt); err != nil {
			return nil, nil, err
		}
	}
	// GROUP BY 1.0 / ORDER BY 1e0 are constants, not positions
	// (catalog_number_constants.go). WITH ROLLUP gets the items as written:
	// its levels compare each group expression with the select list and
	// GROUPING() arguments by text, and wrap the constants again when they
	// run (#408).
	written := stmt
	stmt = numberConstantsNotOrdinals(stmt)
	// Aggregates of this statement inside its subqueries
	// (catalog_outer_aggregate_nested.go).
	stmt, err := cat.markNestedOuterAggregates(stmt)
	if err != nil {
		return nil, nil, err
	}
	// ONLY_FULL_GROUP_BY, before rollup, fast paths, LIMIT 0 and streams
	// (catalog_group_check.go); off for the statement's nested selects.
	if canReleaseLock {
		if err := cat.checkGroupOnAggregate(written); err != nil {
			return nil, nil, err
		}
	}
	if stmt.Rollup && len(stmt.GroupBy) > 0 {
		if err := cat.rollupGroupingError(written); err != nil {
			return nil, nil, err
		}
	}
	restoreGroupCheck, err := cat.checkOnlyFullGroupBy(stmt)
	if err != nil {
		return nil, nil, err
	}
	defer restoreGroupCheck()
	if stmt.Rollup && len(stmt.GroupBy) > 0 {
		return cat.selectRollup(written, args)
	}
	if hasJSONTables(stmt) {
		expanded, cleanup, err := cat.expandJSONTables(stmt, args)
		if err != nil {
			return nil, nil, err
		}
		defer cleanup()
		stmt = expanded
	}
	if hasJoinGroups(stmt) {
		expanded, err := cat.expandJoinGroups(stmt)
		if err != nil {
			return nil, nil, err
		}
		stmt = expanded
	}
	if len(stmt.Joins) > 0 && len(sharedAliasRefs(stmt)) > 0 {
		expanded, err := cat.expandSharedAliases(stmt)
		if err != nil {
			return nil, nil, err
		}
		stmt = expanded
	}
	// Before resolvePositionalRefs, which turns ORDER BY 1 over SELECT 5
	// into the literal 5.
	if err := checkOrdinalRefs(stmt); err != nil {
		return nil, nil, err
	}
	if canReleaseLock {
		if err := cat.checkOrderGroupNames(stmt); err != nil {
			return nil, nil, err
		}
		if err := cat.checkDistinctOrderBy(stmt); err != nil {
			return nil, nil, err
		}
	}
	if err := validateSelectBounds(cat, stmt, args); err != nil {
		return nil, nil, err
	}
	stmt = inlineOuterAggregates(stmt)
	beforeHavingFilter := stmt
	stmt = havingAsRowFilter(stmt)
	stmt = whereConditionsIntoJoins(stmt)
	stmt = cat.expandInvisibleStars(stmt)
	stmt = cat.enumAggregatesAsNumbers(stmt)
	stmt, _ = cat.orderedVariableAssignments(stmt)

	// Apply query optimization only when the query has something to optimize.
	// Skip the expensive allocator for simple SELECTs without WHERE/JOINs/etc.
	needsOptimize := stmt.Where != nil || len(stmt.Joins) > 0 || stmt.GroupBy != nil ||
		stmt.Having != nil || len(stmt.OrderBy) > 0 || stmt.Distinct ||
		len(stmt.Columns) == 0 || stmt.Limit != nil || stmt.Offset != nil ||
		stmt.AsOf != nil
	if needsOptimize {
		if optimizedStmt, err := cat.getQueryOptimizer().OptimizeSelect(stmt); err == nil && optimizedStmt != nil {
			stmt = optimizedStmt
		}
	}

	// Resolve positional references in GROUP BY and ORDER BY (e.g., GROUP BY 1, ORDER BY 2)
	stmt = cat.groupByJoinAliases(stmt)
	stmt = resolvePositionalRefs(stmt, cat.starColumnLookup(stmt), cat.sourceColumnNames(stmt))
	stmt = cat.normalizeUsingJoins(stmt)
	cat.prepareFullTextStats(stmt, args) // MATCH relevance (catalog_fulltext_match.go)
	infoCleanup, err := cat.registerInformationSchemaTables(stmt)
	if err != nil {
		return nil, nil, err
	}
	defer infoCleanup()
	checked := stmt
	if stmt != beforeHavingFilter && beforeHavingFilter.Having != nil && stmt.Having == nil {
		// A HAVING moved into WHERE still reports its names as the
		// HAVING clause's, as MySQL does.
		cp := *stmt
		cp.Where, cp.Having = beforeHavingFilter.Where, beforeHavingFilter.Having
		checked = &cp
	}
	if err := cat.checkSingleTableColumnRefs(checked); err != nil {
		return nil, nil, err
	}
	if err := cat.checkJoinColumnRefs(checked); err != nil {
		return nil, nil, err
	}
	if err := cat.checkTemporalConstantComparisons(checked); err != nil {
		return nil, nil, err
	}

	// Handle AS OF temporal queries
	queryTime := time.Now()
	if stmt.AsOf != nil {
		ts, err := cat.evaluateTemporalExpr(stmt.AsOf, args)
		if err != nil {
			return nil, nil, fmt.Errorf("AS OF expression error: %w", err)
		}
		queryTime = *ts
	}

	// Handle SELECT without FROM clause (scalar expressions)
	if stmt.From == nil {
		return cat.executeScalarSelect(stmt, args)
	}

	rlsNeedsBaseRows := cat.selectNeedsFullRowsForRLS(stmt.From.Name)

	// Fast path: SELECT COUNT(*) FROM table [WHERE ...] — skip row decoding.
	// Neither fast path locks rows: a locking read (FOR UPDATE/SHARE, a
	// SERIALIZABLE read) takes the locking block below.
	if !rlsNeedsBaseRows && !isLockingRead(stmt) {
		if cols, rows, ok, err := cat.tryCountStarFastPath(stmt, args, queryTime); err != nil {
			return nil, nil, err
		} else if ok {
			return cols, rows, nil
		}
	}

	// Fast path: SELECT SUM/AVG/MIN/MAX/COUNT(col) FROM table — streaming aggregates
	if !rlsNeedsBaseRows && !isLockingRead(stmt) {
		if cols, rows, ok, err := cat.trySimpleAggregateFastPath(stmt, args, whole); err != nil {
			return nil, nil, err
		} else if ok {
			return cols, rows, nil
		}
	}

	// Handle derived tables: FROM (SELECT ...) AS alias or FROM (SELECT ... UNION ...) AS alias
	if stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil {
		if len(stmt.Joins) == 0 {
			// The outer query reads the derived rows as they come when it
			// can (catalog_derived_stream.go).
			from := stmt.From
			unmark := markOrderFreeDerived(stmt, from)
			cols, rows, handled, innerErr, err := cat.streamOuterQuery(stmt, args, cat.refCollations(from), sink, !canReleaseLock, func(fn batchFunc) error {
				return cat.eachDerivedBatch(from, args, fn)
			})
			unmark()
			if innerErr != nil {
				return nil, nil, fmt.Errorf("error in derived table '%s': %w", from.Alias, innerErr)
			}
			if handled {
				return cols, rows, err
			}
		}
		subCols, subRows, err := cat.executeDerivedTable(stmt.From, args)
		if err != nil {
			return nil, nil, fmt.Errorf("error in derived table '%s': %w", stmt.From.Alias, err)
		}
		subColls := cat.refCollations(stmt.From)
		if len(stmt.Joins) == 0 {
			return cat.applyOuterQuery(stmt, subCols, subRows, args, subColls)
		}
		// Derived table with JOINs: register as a per-query result so
		// executeSelectWithJoin can resolve it. The goroutine-local overlay
		// keeps concurrent queries using the same alias isolated (the shared
		// cteResults map raced under the read lock).
		cleanup := cat.setLocalCTEResult(stmt.From.Alias, &cteResultSet{columns: subCols, rows: subRows, collations: subColls})
		defer cleanup()
		// Fall through to normal JOIN handling
	}

	// Check if it's a pre-computed CTE result (from recursive CTE execution)
	if cteRes, ok := cat.lookupCTEResult(stmt.From.Name); ok {
		if result, handled := cat.handleCTEResult(stmt, args, cteRes); handled {
			return result.cols, result.rows, result.err
		}
		// CTE with JOINs: fall through to executeSelectWithJoin
	}

	// Check if it's a view first
	handled, viewCols, viewRows, viewCleanup, viewErr := cat.tryViewSelect(stmt, args, whole)
	if viewCleanup != nil {
		defer viewCleanup()
	}
	if handled {
		return viewCols, viewRows, viewErr
	}

	// Not a view - try to get as a table (or CTE result for JOIN queries)
	table, fromCleanup, err := cat.resolveFromTable(stmt.From.Name)
	if fromCleanup != nil {
		defer fromCleanup()
	}
	if err != nil {
		return nil, nil, err
	}
	// Errors name the scanned rows' columns by their table (`db`.`t`.`c`).
	defer bindErrorTable(table)()

	mainTableRef := stmt.From.Name
	if stmt.From.Alias != "" {
		mainTableRef = stmt.From.Alias
	}

	selectCols, returnColumns, hasAggregates, err := cat.buildSelectColumnInfo(stmt, table, mainTableRef)
	if err != nil {
		return nil, nil, err
	}
	if err := validateSelectReferences(stmt, table, selectCols); err != nil {
		return nil, nil, err
	}
	if err := cat.checkAmbiguousColumns(checked, table); err != nil {
		return nil, nil, err
	}

	// An aggregate in HAVING (with no aggregate in the SELECT list and no GROUP
	// BY) still requires the aggregate path — the whole table is one group and
	// HAVING filters it. Without this, hasAggregates was false, the plain
	// row-scan path ran, and HAVING was silently dropped (e.g.
	// `SELECT name FROM t HAVING COUNT(*) > 5` returned every row).
	if !hasAggregates && exprHasAggregate(stmt.Having) {
		hasAggregates = true
	}
	// So does an aggregate read only by a window function
	// (RANK() OVER (ORDER BY AVG(x)), SUM(MAX(x)) OVER ()): the query is one
	// group, as in MySQL, where it returned one row per table row.
	if !hasAggregates && windowsReadAggregates(selectCols) {
		hasAggregates = true
	}

	// SELECT ... FOR UPDATE on a simple single-table query: record the matched
	// rows in the transaction read set so a concurrent modification aborts this
	// transaction at commit (optimistic row locking → lost-update prevention for
	// the read-modify-write pattern). Restricted to simple queries; joins/
	// aggregates/subqueries fall back to plain Read Committed.
	if isLockingRead(stmt) {
		// FOR SHARE takes shared row locks (catalog_row_locks.go).
		// A nested query's own clause (SERIALIZABLE reads lock every
		// query block) puts the enclosing one's mode back when it ends.
		if ts := cat.getCurrentTxn(); ts != nil {
			prev := ts.shareLocking
			ts.shareLocking = stmt.Locking.Mode == "SHARE"
			defer func() { ts.shareLocking = prev }()
		}
	}
	if isLockingRead(stmt) && table != nil &&
		table.Partition == nil && len(stmt.Joins) == 0 && !hasAggregates &&
		len(stmt.GroupBy) == 0 && !hasSubqueries(stmt) {
		if forUpdateOrderedEligible(table, stmt) {
			// LIMIT, SKIP LOCKED, NOWAIT (catalog_for_update_skip.go): the
			// result is read from the rows locked here.
			restricted, err := cat.lockForUpdateOrdered(table, stmt, args, queryTime)
			if err != nil {
				return nil, nil, err
			}
			stmt = restricted
		} else if err := cat.recordForUpdateReads(table, stmt, args, queryTime); err != nil {
			return nil, nil, err
		}
	} else if isLockingRead(stmt) {
		// Joins, aggregates, GROUP BY, subqueries: lock each base table's
		// rows through its primary key (catalog_for_update_join.go).
		if err := cat.recordForUpdateJoinReads(stmt, args, queryTime, hasAggregates); err != nil {
			return nil, nil, err
		}
	}

	// Handle JOINs if present
	if len(stmt.Joins) > 0 {
		// Check if we need GROUP BY or aggregates with JOIN
		if hasAggregates || len(stmt.GroupBy) > 0 {
			// Add hidden aggregates from HAVING and ORDER BY clauses that aren't in SELECT
			augSelectCols, hiddenHavingCount := addHiddenHavingAggregates(stmt.Having, selectCols, mainTableRef)
			augSelectCols, hiddenOrderByCount := addHiddenOrderByAggregates(stmt.OrderBy, augSelectCols, mainTableRef)
			// Aggregates read only by window functions are hidden group
			// columns, as on the single-table path.
			augSelectCols, hiddenWindowCount := addHiddenOrderByAggregates(windowAggregateRefs(augSelectCols), augSelectCols, mainTableRef)
			hiddenOrderExprCount, hiddenWindowExprCount := 0, 0
			if len(stmt.GroupBy) > 0 {
				augSelectCols, hiddenOrderExprCount = addHiddenGroupOrderByExprs(stmt.OrderBy, augSelectCols)
				// Grouped columns a window reads but the SELECT list leaves
				// out, as on the single-table path: OVER (ORDER BY sex) ...
				// GROUP BY sex without sex selected read sex as NULL, so the
				// window kept the groups' order.
				augSelectCols, hiddenWindowExprCount = addHiddenWindowGroupColumns(windowAggregateRefs(augSelectCols), augSelectCols, cat.staticSourceColumnNames(stmt))
			}
			hiddenCount := hiddenHavingCount + hiddenOrderByCount + hiddenWindowCount + hiddenOrderExprCount + hiddenWindowExprCount
			// A nested statement's sink, or a top-level statement's client
			// sink, takes the groups' rows as they are made when nothing
			// processes them afterwards, as on the single-table path
			// (catalog_group_emit.go).
			var emit RowSink
			var spool *rowSpool
			if hiddenCount == 0 && !hasGroupWindows(augSelectCols) &&
				len(stmt.OrderBy) == 0 && !stmt.Distinct && stmt.Limit == nil && stmt.Offset == nil {
				if emit, spool, err = cat.groupEmitTarget(sink, !canReleaseLock); err != nil {
					return nil, nil, err
				}
			}
			cols, rows, err := cat.executeSelectWithJoinAndGroupBy(stmt, args, augSelectCols, returnColumns, emit)
			keepGroupSpool(sink, spool, err)
			if err != nil {
				return nil, nil, err
			}
			// Window functions over the groups (they were left NULL here),
			// before ORDER BY, OFFSET and LIMIT.
			for _, ci := range augSelectCols {
				if ci.isWindow || len(ci.embeddedWindows) > 0 {
					rows = cat.evaluateWindowFunctions(rows, augSelectCols, nil, stmt, args, nil)
					break
				}
			}
			// Apply ORDER BY for JOIN+GROUP BY results
			if len(stmt.OrderBy) > 0 {
				rows = cat.applyGroupByOrderBy(rows, augSelectCols, stmt.OrderBy)
			}
			// SELECT DISTINCT over the groups, on the visible columns only
			// (hidden HAVING/ORDER BY columns differ between groups); it
			// was not applied on this path, so repeated rows came back.
			if stmt.Distinct {
				visible := len(augSelectCols) - hiddenCount
				rows = distinctOnPrefix(rows, visible, selectColFolds(augSelectCols, visible))
			}
			// Apply OFFSET
			if stmt.Offset != nil {
				offsetVal, err := evaluateExpression(cat, nil, nil, stmt.Offset, args)
				if err == nil {
					if offset, ok := toInt(offsetVal); ok && offset > 0 {
						if offset >= len(rows) {
							rows = nil
						} else {
							rows = rows[offset:]
						}
					}
				}
			}
			// Apply LIMIT
			if stmt.Limit != nil {
				limitVal, err := evaluateExpression(cat, nil, nil, stmt.Limit, args)
				if err == nil {
					if limit, ok := toInt(limitVal); ok && limit >= 0 && int(limit) <= len(rows) {
						rows = rows[:limit]
					}
				}
			}
			// Remove hidden columns from result rows
			if hiddenCount > 0 {
				visibleCount := len(augSelectCols) - hiddenCount
				for i, row := range rows {
					if len(row) > visibleCount {
						rows[i] = row[:visibleCount]
					}
				}
			}
			return cols, rows, nil
		}
		if cols, rows, ok, err := cat.batchedOrderedJoin(stmt, args, selectCols); ok {
			return cols, rows, err
		}
		if sink != nil {
			// A bound sink takes the rows as they are joined
			// (catalog_join_stream.go).
			if cols, ok, err := cat.streamJoin(stmt, args, selectCols, sink, !canReleaseLock); ok {
				return cols, nil, err
			}
		}
		return cat.executeSelectWithJoin(stmt, args, selectCols)
	}

	// If we have aggregates or GROUP BY, handle them differently
	if hasAggregates || len(stmt.GroupBy) > 0 {
		// Add hidden aggregates from HAVING and ORDER BY clauses that aren't in SELECT
		augSelectCols, hiddenHavingCount := addHiddenHavingAggregates(stmt.Having, selectCols, mainTableRef)
		augSelectCols, hiddenOrderByCount := addHiddenOrderByAggregates(stmt.OrderBy, augSelectCols, mainTableRef)
		// Aggregates read by window functions (OVER (ORDER BY SUM(x))) but
		// absent from the SELECT list are computed as hidden group columns.
		augSelectCols, hiddenWindowCount := addHiddenOrderByAggregates(windowAggregateRefs(augSelectCols), augSelectCols, mainTableRef)
		hiddenOrderExprCount, hiddenWindowExprCount := 0, 0
		if len(stmt.GroupBy) > 0 {
			augSelectCols, hiddenOrderExprCount = addHiddenGroupOrderByExprs(stmt.OrderBy, augSelectCols)
			// Grouped columns a window reads but the SELECT list leaves out
			// (SUM(h) OVER (ORDER BY id) ... GROUP BY t, h, id) are hidden
			// group columns too; the window read them as NULL, so every row
			// was a peer and got the partition total.
			augSelectCols, hiddenWindowExprCount = addHiddenWindowGroupColumns(windowAggregateRefs(augSelectCols), augSelectCols, cat.staticSourceColumnNames(stmt))
		}
		hiddenCount := hiddenHavingCount + hiddenOrderByCount + hiddenWindowCount + hiddenOrderExprCount + hiddenWindowExprCount
		groupedWindows := false
		for _, ci := range augSelectCols {
			if ci.isWindow || len(ci.embeddedWindows) > 0 {
				groupedWindows = true
				break
			}
		}
		// With window functions, ORDER BY, DISTINCT, OFFSET and LIMIT run
		// after the windows (MySQL's order): sorting first left ORDER BY
		// <window alias> reading NULLs, and LIMIT cut the rows the windows
		// see.
		groupStmt := stmt
		if groupedWindows {
			cp := *stmt
			cp.OrderBy, cp.Distinct, cp.Offset, cp.Limit = nil, false, nil, nil
			groupStmt = &cp
		}
		// A nested statement's sink (an outer query reading a derived
		// table row by row), or a top-level statement's client sink, takes
		// the groups' rows as they are made when nothing processes them
		// afterwards (catalog_group_emit.go).
		var emit RowSink
		var spool *rowSpool
		if hiddenCount == 0 && !groupedWindows &&
			len(stmt.OrderBy) == 0 && !stmt.Distinct && stmt.Limit == nil && stmt.Offset == nil {
			if emit, spool, err = cat.groupEmitTarget(sink, !canReleaseLock); err != nil {
				return nil, nil, err
			}
		}
		var coverOrder []*query.OrderByExpr
		if whole {
			coverOrder = cat.ungroupedCoveringOrder(table, groupStmt)
		}
		cols, rows, err := cat.computeAggregatesOrdered(table, groupStmt, args, augSelectCols, returnColumns, emit, coverOrder)
		keepGroupSpool(sink, spool, err)
		if err != nil {
			return nil, nil, err
		}
		// Window functions are evaluated on the GROUP BY branch too. This
		// branch returns early, before the window-detection block further
		// down, so no window column was ever evaluated for a GROUP BY query.
		// so without this every window column in an aggregate query stayed
		// NULL (even ROW_NUMBER() OVER (ORDER BY g)). table is passed as nil:
		// rows here are aggregated group rows, so evalWindowExprOnRow's
		// table-column index fallback would read the wrong element; resolution
		// must go through the selectCols scan, as on the JOIN path.
		for _, ci := range augSelectCols {
			if !ci.isWindow && len(ci.embeddedWindows) == 0 {
				continue
			}
			rows = cat.evaluateWindowFunctions(rows, augSelectCols, nil, stmt, args, nil)
			break
		}
		if groupedWindows {
			cat.markGroupOrderByFolds(stmt, augSelectCols, table.Columns)
			if stmt.Distinct {
				cat.markResultColumnFolds(stmt, augSelectCols, table.Columns)
			}
			rows = cat.applyGroupByPostProcessing(rows, stmt, augSelectCols, args, len(augSelectCols)-hiddenCount)
		}
		// Remove hidden columns only after window evaluation, which may read
		// hidden aggregate columns.
		if hiddenCount > 0 {
			visibleCount := len(augSelectCols) - hiddenCount
			for i, row := range rows {
				if len(row) > visibleCount {
					rows[i] = row[:visibleCount]
				}
			}
		}
		return cols, rows, nil
	}

	// Without ORDER BY, MySQL returns rows read through a covering
	// secondary index in its order (catalog_covering_order.go).
	windows := false
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 {
			windows = true
			break
		}
	}
	if len(stmt.OrderBy) == 0 && stmt.AsOf == nil && whole {
		if order := cat.coveringScanOrder(table, stmt, windows); order != nil {
			cp := *stmt
			cp.OrderBy = order
			stmt = &cp
		}
	} else if len(stmt.OrderBy) > 0 && stmt.AsOf == nil && whole && len(stmt.GroupBy) == 0 && !windows {
		// An ORDER BY a covering index serves leaves ties in its order.
		if order := cat.coveringOrderTies(table, stmt, false); order != nil {
			cp := *stmt
			cp.OrderBy = order
			stmt = &cp
		}
	}

	// Add hidden ORDER BY columns not in SELECT list
	hiddenOrderByCols := 0
	if len(stmt.OrderBy) > 0 {
		selectCols, hiddenOrderByCols = addHiddenOrderByCols(stmt.OrderBy, selectCols, table)
	}
	markFoldingSelectColsExprs(cat, selectCols, table, stmt.Columns)
	markHiddenOrderByFolds(cat, selectCols, table, stmt.OrderBy)

	// Detect window functions early so we can collect full rows for ORDER BY evaluation
	hasWindowFuncs := false
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 {
			hasWindowFuncs = true
			break
		}
	}
	collectFullRows := hasWindowFuncs || rlsNeedsBaseRows
	// Prepare scan parameters while holding catalog lock.
	// Materialized views have no physical B-tree; resolveFromTable stores
	// their data in cteResults, so only suppress missing physical storage when
	// that materialized-view snapshot is present.
	var mvRows [][]interface{}
	var isMV bool
	trees, err := cat.getTableTreesForWhere(table, stmt.From.Alias, stmt.Where, args, cat.buildFDWScanOptions(stmt, args))
	if err != nil {
		cteRes, ok := cat.lookupCTEResult(stmt.From.Name)
		if !ok {
			return nil, nil, err
		}
		mvRows = cteRes.rows
		isMV = true
	}
	var indexMatches []string
	var useIndex bool
	var coveringRows [][]interface{}
	var useCovering bool
	// Indexes hold only live rows, so an AS OF query (which also sees rows
	// deleted after its time) scans the table; with the index it missed them.
	if !isMV && !collectFullRows && !hasWindowFuncs && stmt.AsOf == nil && stmt.Limit != nil && len(stmt.OrderBy) == 1 && !cat.limitIsZero(stmt, args) {
		// Paginated ORDER BY <indexed TEXT/DATETIME> LIMIT n served purely from
		// a single-column or composite covering index with zero table reads.
		coveringRows, useCovering, err = cat.tryCoveringOrderedIndexScan(table, stmt, selectCols, args, hasWindowFuncs)
		if err != nil {
			return nil, nil, err
		}
	}
	if !useCovering && stmt.Where != nil && stmt.AsOf == nil && !isMV {
		// An equality matching much of the table under ORDER BY ... LIMIT
		// is cheaper walked in order (decided before the lookup lists
		// every match; preferOrderedWalk).
		indexMatches, useIndex = cat.orderedWalkBeforeLookup(table, stmt, args, hasWindowFuncs)
	}
	if !useIndex && !useCovering && stmt.Where != nil && stmt.AsOf == nil && !isMV {
		// Equalities on an index's leading columns and ORDER BY its next
		// column ... LIMIT: walk that range (catalog_order_composite.go).
		indexMatches, useIndex = cat.compositeOrderedCandidates(table, stmt, args, hasWindowFuncs)
	}
	if !useIndex && !useCovering && !isMV && !collectFullRows && !hasWindowFuncs && stmt.Where != nil && stmt.AsOf == nil && !cat.limitIsZero(stmt, args) {
		// Covering index-only scan: answer SELECT directly from the secondary
		// index B+Tree without reading any rows from the primary table tree.
		coveringRows, useCovering, err = cat.tryCoveringIndexScan(table, stmt, selectCols, args)
		if err != nil {
			return nil, nil, err
		}
	}
	if !useIndex && !useCovering && stmt.Where != nil && stmt.AsOf == nil && !isMV && cat.rangeOnOrderColumn(table, stmt, args, hasWindowFuncs) {
		// `WHERE created >= ? ORDER BY created LIMIT 10`: walk the index
		// from the bound instead of listing every key of the range to sort
		// it (15,000 keys for 10 rows).
		indexMatches, useIndex = cat.orderedIndexCandidates(table, stmt, args, hasWindowFuncs)
	}
	if !useIndex && !useCovering && stmt.Where != nil && stmt.AsOf == nil {
		indexMatches, useIndex, err = cat.useIndexForQueryWithArgs(stmt.From.Name, stmt.Where, args, stmt.From.Alias)
		if err != nil {
			return nil, nil, err
		}
	}
	if !useIndex && !useCovering && !isMV {
		if keys, ok := cat.orderedPKCandidates(table, stmt, args, hasWindowFuncs); ok {
			indexMatches, useIndex = keys, true
		} else if keys, ok := cat.orderedIndexCandidates(table, stmt, args, hasWindowFuncs); ok {
			indexMatches, useIndex = keys, true
		} else if keys, ok := cat.unorderedLimitCandidates(table, stmt, args, hasWindowFuncs); ok {
			indexMatches, useIndex = keys, true
		}
	} else if useIndex && !isMV && cat.preferOrderedWalk(table, stmt, args, hasWindowFuncs, len(indexMatches)) {
		// `WHERE status = ? ORDER BY created_at DESC LIMIT 20`: an equality
		// that matches much of the table gave every match to sort (93 ms
		// on 200,000 rows); walking the ORDER BY column's order and
		// stopping at LIMIT reads a few rows.
		if keys, ok := cat.orderedPKCandidates(table, stmt, args, hasWindowFuncs); ok {
			indexMatches = keys
		} else if keys, ok := cat.orderedIndexCandidates(table, stmt, args, hasWindowFuncs); ok {
			indexMatches = keys
		}
	}
	// For statements without subqueries, release the catalog lock during the
	// heavy scan so writes can proceed. Subqueries would recursively call
	// selectLocked, making lock release unsafe (non-reentrant RWMutex).
	// To enable lock release, we capture all metadata that the scan needs
	// while the lock is still held. This eliminates the lock-as-read-serialize bottleneck.
	tableSnapshot := TableSnapshot{
		Def:          table,
		Columns:      selectCols,
		ReturnCols:   returnColumns,
		IndexMatches: indexMatches,
		UseIndex:     useIndex,
		CoveringRows: coveringRows,
		UseCovering:  useCovering,
		SchemaVer:    cat.schemaVersion.Load(),
		BackwardTies: cat.indexBackwardTies(table, stmt),
	}
	if !isMV && len(trees) == 0 {
		if cteRes, ok := cat.lookupCTEResult(stmt.From.Name); ok {
			mvRows = cteRes.rows
			isMV = true
		}
	}
	if !useIndex && !useCovering && !isMV && !cat.limitIsZero(stmt, args) {
		cat.selectScans.Add(1)
	}
	if !tableSnapshot.BackwardTies {
		if useIndex && !useCovering && !isMV && table.Partition == nil {
			// Rows read through a secondary index's range reach the sort
			// in its order (catalog_index_candidate_order.go).
			tableSnapshot.filesort = cat.mysqlIndexFilesortPlan(table, stmt, args, selectCols, hasWindowFuncs, len(indexMatches))
		}
		if tableSnapshot.filesort == nil {
			tableSnapshot.filesort = cat.mysqlFilesortPlan(table, stmt, args, selectCols, hasWindowFuncs, useCovering, isMV)
		}
	}
	canUnlock := canReleaseLock && !hasSubqueries(stmt)
	// A statement whose rows need only OFFSET and LIMIT after the scan
	// may pass them to a bound sink (catalog_row_stream.go). The scan runs
	// without the catalog lock, since the sink may wait for a client.
	sinkOK := sink != nil && (canUnlock || !canReleaseLock)
	var sinkFn RowSink
	if sinkOK {
		sinkFn = sink.sink
	}
	// A top-level statement with subqueries scans holding the lock: a
	// client sink takes its rows through a spool, replayed by Select
	// (catalog_subquery_stream.go).
	var spool *rowSpool
	if sink != nil && !sinkOK {
		fn, sp, ok, err := cat.lockedScanSink(sink, returnColumns)
		if err != nil {
			return nil, nil, err
		}
		sinkOK, sinkFn, spool = ok, fn, sp
	}
	tableSnapshot.hiddenOrderBy = hiddenOrderByCols
	if sinkOK && len(stmt.OrderBy) == 0 && (!stmt.Distinct || cat.distinctInScan(stmt, hasWindowFuncs)) && !hasWindowFuncs && hiddenOrderByCols == 0 && !collectFullRows && !(cat.enableRLS && cat.rlsManager != nil) {
		tableSnapshot.Sink = sinkFn
	}
	// One with an ORDER BY (and no DISTINCT) passes them sorted, through
	// an external sort past sortSpillBytes (catalog_order_spill.go).
	if sinkOK && len(stmt.OrderBy) > 0 && !stmt.Distinct && !hasWindowFuncs && !collectFullRows && !(cat.enableRLS && cat.rlsManager != nil) {
		tableSnapshot.Sink = sinkFn
		tableSnapshot.sortSink = sink
		tableSnapshot.hiddenOrderBy = hiddenOrderByCols
	}
	// Ranking windows pass them in the window's order, through the same
	// sort (catalog_window_stream.go), and then through a second one by
	// the statement's ORDER BY.
	if sinkOK && hasWindowFuncs && !rlsNeedsBaseRows && !(cat.enableRLS && cat.rlsManager != nil) && len(selectCols) == len(returnColumns)+hiddenOrderByCols {
		if ws := cat.windowStreamFor(stmt, selectCols, table); ws != nil {
			tableSnapshot.Sink = sinkFn
			tableSnapshot.sortSink = sink
			tableSnapshot.windowSort = ws
			tableSnapshot.hiddenOrderBy = hiddenOrderByCols
		}
	}
	if spool != nil && tableSnapshot.Sink == nil {
		spool.close() // the statement's shape holds its rows
		spool = nil
	}
	if canUnlock {
		cat.mu.RUnlock()
	}
	cols, rows, err := cat.selectUnlocked(tableSnapshot, stmt, args, collectFullRows, queryTime, trees, mvRows, isMV, cat.parallelWorkers, cat.parallelThreshold, returnColumns, hiddenOrderByCols, hasWindowFuncs, canUnlock)
	keepGroupSpool(sink, spool, err)
	return cols, rows, err
}

func (cat *Catalog) canApplySelectPostProcessUnlocked() bool {
	return !cat.enableRLS || cat.rlsManager == nil
}

func (cat *Catalog) selectNeedsFullRowsForRLS(tableName string) bool {
	if !cat.enableRLS || cat.rlsManager == nil || !cat.rlsManager.IsEnabled(tableName) {
		return false
	}
	rlsCtx := cat.currentRLSCtx()
	if rlsCtx == nil {
		return false
	}
	// A nil context means the engine never routed through SelectWithContext,
	// and a bypass context is privileged. Anything else - including a non-nil
	// context carrying an empty identity - must collect full rows so
	// checkRowAccessLocked decides (deny, or allow under bypass).
	return !rlsBypassed(rlsCtx)
}

// scanTableRowsWithSnapshot is a thin wrapper around scanTableRows that accepts
// a TableSnapshot instead of individual parameters. This enables the caller to
// capture all needed metadata while holding the lock, then release the lock
// before scanning.
func (cat *Catalog) scanTableRowsWithSnapshot(snap TableSnapshot, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool, queryTime time.Time, trees []btree.TreeStore, mvRows [][]interface{}, isMV bool, parallelWorkers int, parallelThreshold int) ([][]interface{}, [][]interface{}, error) {
	return cat.scanTableRows(snap.Def, stmt, args, snap.Columns, hasWindowFuncs, queryTime, trees, snap.IndexMatches, snap.UseIndex, snap.CoveringRows, snap.UseCovering, mvRows, isMV, parallelWorkers, parallelThreshold, snap.BackwardTies, snap.Sink, snap.ReturnCols, snap.sortSink, snap.hiddenOrderBy, snap.windowSort, snap.filesort)
}

// limitIsZero reports a SELECT with LIMIT 0, which returns no rows
// whatever else it does (LIMIT applies after grouping, sorting and
// DISTINCT), so its paths need not read the table.
func (cat *Catalog) limitIsZero(stmt *query.SelectStmt, args []interface{}) bool {
	if stmt.Limit == nil {
		return false
	}
	v, err := evaluateExpression(cat, nil, nil, stmt.Limit, args)
	if err != nil {
		return false
	}
	n, ok := toInt(v)
	return ok && n == 0
}

// scanTableRows reads rows from the table using index lookup, materialized view data, or full scan.
func (cat *Catalog) scanTableRows(table *TableDef, stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, hasWindowFuncs bool, queryTime time.Time, trees []btree.TreeStore, indexMatches []string, useIndex bool, coveringRows [][]interface{}, useCovering bool, mvRows [][]interface{}, isMV bool, parallelWorkers int, parallelThreshold int, backwardTies bool, sink RowSink, sinkColumns []string, sortSink *rowSinkBinding, hiddenOrderBy int, windowSort []*windowStream, fs *filesortPlan) ([][]interface{}, [][]interface{}, error) {
	cc := cat.newCancelCheck()
	var rows [][]interface{}
	var windowFullRows [][]interface{}
	// ORDER BY ... LIMIT keeps the page's rows only (catalog_order_topn.go).
	top := cat.scanTopN(stmt, args, selectCols, hasWindowFuncs, backwardTies, hiddenOrderBy)
	if fs != nil {
		top = nil // filesort's order needs every row (catalog_filesort_ties.go)
	}
	// A streamed ORDER BY whose page is too large for top-N sorts its
	// rows on the way to the sink (catalog_order_spill.go).
	var sorted *sortedScan
	var chain []*sortedScan // the sorts after sorted, each fed by the one before
	if sortSink != nil && len(windowSort) > 0 {
		// Ranking windows: the rows sorted by their window keys
		// (catalog_window_stream.go), then by the ORDER BY (ties in the
		// window's order, as applyOrderBy's stable sort leaves them).
		top = nil
		sorted = cat.newWindowSortedScan(sortSink, windowSort[0])
		defer sorted.close()
		for _, w := range windowSort[1:] {
			next := cat.newWindowSortedScan(sortSink, w)
			defer next.close()
			chain = append(chain, next)
		}
		if len(stmt.OrderBy) > 0 {
			ordered := cat.newSortedScan(sortSink, stmt, selectCols, hiddenOrderBy, false)
			defer ordered.close()
			chain = append(chain, ordered)
		}
	} else if sortSink != nil && (top == nil || top.k > maxStreamTopNRows) {
		top = nil
		sorted = cat.newSortedScan(sortSink, stmt, selectCols, hiddenOrderBy, backwardTies)
		if sorted != nil {
			sorted.filesort = fs
			defer sorted.close()
		}
	}
	// DISTINCT drops repeated rows as they are read (catalog_distinct_scan.go).
	dist := cat.newDistinctScan(stmt, selectCols, hasWindowFuncs)
	if dist != nil {
		defer dist.close()
	}
	// A bound sink takes the rows as they are read (catalog_row_stream.go).
	var stream *rowStream
	if sink != nil && top == nil {
		stream = cat.newRowStream(sink, sinkColumns, stmt, args)
	}
	var streamErr error
	// keep takes a result row (and the table row it was made from); true
	// stops the scan (a streamed LIMIT).
	keep := func(row, full []interface{}) bool {
		if sorted != nil {
			if len(windowSort) > 0 {
				row = extendWindows(windowSort, cat, row, full, selectCols, table, args)
			}
			if err := sorted.add(row); err != nil {
				streamErr = err
				return true
			}
			return false
		}
		if dist != nil {
			if fresh, err := dist.first(row); err != nil || !fresh {
				if err != nil {
					streamErr = err
				}
				return err != nil
			}
			if stream == nil {
				// Kept rows outlive the scan's buffers and blocks.
				row = detachRow(row, nil)
			}
		}
		switch {
		case stream != nil:
			stop, err := stream.add(row)
			if err != nil {
				streamErr = err
			}
			return stop
		case top != nil:
			top.offer(row)
			return false
		}
		rows = append(rows, row)
		return false
	}

	if len(trees) == 0 && !isMV {
		return nil, nil, nil
	}
	// The columns decoded from stored rows: those the statement reads.
	readCols := cat.scanReadColumns(stmt, table, selectCols)

	// LIMIT 0 returns no rows whatever else the query does (LIMIT applies
	// after sorting, grouping and DISTINCT), so nothing is read. A MySQL
	// COM_STMT_PREPARE learns a query's columns this way (DB.PrepareColumns).
	if cat.limitIsZero(stmt, args) {
		return nil, nil, nil
	}

	// Compute early termination limit for LIMIT/OFFSET without ORDER BY/DISTINCT/window.
	earlyLimit := 0
	if stmt.Limit != nil && len(stmt.OrderBy) == 0 && (!stmt.Distinct || dist != nil) && !hasWindowFuncs {
		if limitVal, err := evaluateExpression(cat, nil, nil, stmt.Limit, args); err == nil {
			if limit, ok := toInt(limitVal); ok && limit > 0 {
				earlyLimit = int(limit)
				if stmt.Offset != nil {
					if offsetVal, err := evaluateExpression(cat, nil, nil, stmt.Offset, args); err == nil {
						if offset, ok := toInt(offsetVal); ok && offset > 0 {
							earlyLimit += int(offset)
						}
					}
				}
			}
		}
	}

	// Buffers sized for the table are sized for the rows kept instead
	// when LIMIT or top-N bounds them.
	prealloc := func(n int) int {
		switch {
		case top != nil, stream != nil, dist != nil:
			return 1
		case earlyLimit > 0 && earlyLimit < n:
			return earlyLimit
		}
		return n
	}

	if useCovering {
		for _, fullRow := range coveringRows {
			selectedRow, err := cat.projectSelectedRow(fullRow, selectCols, stmt, table, args, hasWindowFuncs)
			if err != nil {
				return nil, nil, err
			}
			stop := keep(selectedRow, fullRow)
			if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
				break
			}
		}
	} else if useIndex {
		if table.Partition != nil && len(stmt.OrderBy) == 0 {
			indexMatches = cat.orderPartitionCandidates(table, stmt, args, append([]string(nil), indexMatches...))
		} else if (len(stmt.OrderBy) == 0 || fs != nil && fs.indexRead) && len(trees) == 1 {
			indexMatches = cat.orderIndexCandidates(table, stmt, args, append([]string(nil), indexMatches...), trees[0])
		}
		// A single tree reads the candidates a chunk at a time (GetMany: a
		// paged tree reads neighbors in one leaf without a descent each).
		var many multiGetter
		if len(trees) == 1 {
			many, _ = trees[0].(multiGetter)
		}
		chunk := 512
		if earlyLimit > 0 {
			chunk = 64
		}
		var batch [][]byte
		batchStart := 0
		for mi, pk := range indexMatches {
			var valueData []byte
			var found bool
			if many != nil && mi >= batchStart+len(batch) {
				vals, err := many.GetMany(indexMatches[mi:min(len(indexMatches), mi+chunk)])
				if err != nil {
					many, batch = nil, nil // read key by key, as below
				} else {
					batch, batchStart = vals, mi
				}
			}
			if many != nil {
				if v := batch[mi-batchStart]; v != nil {
					valueData, found = v, true
				}
			} else {
				// A partitioned table's key may be in two trees: a keyless
				// row an UPDATE moved leaves its tombstone in the first
				// partition, which hid the live row.
				for _, tree := range trees {
					data, err := tree.Get([]byte(pk))
					if err == nil {
						valueData = data
						found = true
						if len(trees) == 1 || storedRowLive(data, len(table.Columns)) {
							break
						}
					}
				}
			}
			// Read-your-writes: pending writes override committed data.
			if ts := cat.getCurrentTxn(); ts != nil {
				maps := ts.pendingWriteMapsFor(table)
				for _, m := range maps {
					if pw, ok2 := m.get(pk); ok2 {
						valueData = pw.Value
						found = true
						if len(maps) == 1 || storedRowLive(pw.Value, len(table.Columns)) {
							break
						}
					}
				}
			}
			if !found {
				continue
			}
			selectedRow, fullRow, ok, err := cat.filterAndProjectRow(valueData, table, stmt, selectCols, args, queryTime, hasWindowFuncs, readCols)
			if err != nil {
				return nil, nil, err
			}
			if !ok {
				continue
			}
			stop := keep(selectedRow, fullRow)
			if hasWindowFuncs && sorted == nil {
				fullRowCopy := make([]interface{}, len(fullRow))
				copy(fullRowCopy, fullRow)
				windowFullRows = append(windowFullRows, fullRowCopy)
			}
			// LIMIT without ORDER BY stops at the rows it needs, as the
			// full scan does: index candidates are in the order the read
			// gives them (key order, or a secondary index's range order,
			// orderIndexCandidates), so the result is the same, without
			// reading and decoding every candidate row (WHERE s = ? LIMIT
			// 5 read all of s's rows).
			if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
				break
			}
		}
	} else if isMV {
		for _, fullRow := range mvRows {
			if stmt.Where != nil {
				matched, err := evaluateWhere(cat, fullRow, table.Columns, stmt.Where, args)
				if err != nil {
					return nil, nil, err
				}
				if !matched {
					continue
				}
			}
			selectedRow, err := cat.projectSelectedRow(fullRow, selectCols, stmt, table, args, hasWindowFuncs)
			if err != nil {
				return nil, nil, err
			}
			stop := keep(selectedRow, fullRow)
			if hasWindowFuncs && sorted == nil {
				fullRowCopy := make([]interface{}, len(fullRow))
				copy(fullRowCopy, fullRow)
				windowFullRows = append(windowFullRows, fullRowCopy)
			}
			if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
				break
			}
		}
	} else {
		// Fast path: single tree with no pending writes and no parallel execution.
		// Process rows directly from the iterator, skipping pairs/seen allocation.
		ts := cat.getCurrentTxn()
		hasPending := ts != nil
		if hasPending {
			if len(ts.pendingWriteMapsFor(table)) == 0 {
				hasPending = false
			}
		}
		canParallel := parallelWorkers > 0 && stream == nil &&
			len(stmt.OrderBy) == 0 &&
			!stmt.Distinct &&
			!hasWindowFuncs &&
			!hasSubqueries(stmt) &&
			stmt.Limit == nil &&
			stmt.Offset == nil

		if len(trees) == 1 && !hasPending {
			iter, err := trees[0].Scan(nil, nil)
			if err != nil {
				return nil, nil, fmt.Errorf("select: failed to scan table %s: %w", table.Name, err)
			}
			if cap(rows) == 0 && top == nil {
				rows = make([][]interface{}, 0, prealloc(int(trees[0].Size())))
			}
			if hasWindowFuncs && sorted == nil && cap(windowFullRows) == 0 {
				windowFullRows = make([][]interface{}, 0, trees[0].Size())
			}
			numCols := len(table.Columns)
			// A projection that does not return the decoded row itself
			// (SELECT id of a wide table) keeps only its own values,
			// detached: the decoded row and its strings are reused for the
			// next row instead of being held for every row (an IN
			// subquery's 1M ids kept every row's columns, ~150 MB).
			narrow := top == nil && dist == nil && stream == nil && !hasWindowFuncs && !isIdentityProjection(selectCols, numCols)
			// Window functions read rows kept for every row too: those keep
			// the columns the statement names only (joinReadColumns),
			// detached, unless RLS checks them whole
			// (ROW_NUMBER() OVER (ORDER BY c) kept two copies of each row).
			var windowKeep []bool
			if top == nil && dist == nil && stream == nil && hasWindowFuncs && !(cat.enableRLS && cat.rlsManager != nil) && stmt.From != nil {
				narrow = true
				windowKeep = joinReadColumns(stmt, refAlias(stmt.From), table.Columns)
			}
			flatCap := prealloc(int(trees[0].Size())) * numCols
			if narrow {
				flatCap = numCols
			}
			flatBuf := make([]interface{}, 0, flatCap)
			stringBuf := make([]string, flatCap)
			if stream != nil {
				stringBuf = nil // streamed rows outlive the next decode: each has its own
			}
			rowIdx := 0
			stringIdx := 0

			for iter.HasNext() {
				if cc.canceled() {
					iter.Close()
					return nil, nil, cc.err()
				}
				_, valueData, err := iter.NextString()
				if err != nil {
					iter.Close()
					return nil, nil, fmt.Errorf("select: failed to read table %s: %w", table.Name, err)
				}

				if top != nil || dist != nil || narrow {
					stringIdx = 0 // top-N, DISTINCT and narrow projections copy what they keep
				}
				var row []interface{}
				if stream != nil {
					row = make([]interface{}, numCols)
				} else {
					start := rowIdx * numCols
					end := start + numCols
					if end > cap(flatBuf) {
						grow := end - cap(flatBuf)
						if grow < numCols*16 {
							grow = numCols * 16
						}
						flatBuf = append(flatBuf, make([]interface{}, grow)...)
					}
					flatBuf = flatBuf[:end]
					row = flatBuf[start:end]
				}

				vrow, sidx, ok := decodeVersionedRowColumns(valueData, numCols, row, stringBuf, stringIdx, readCols)
				stringIdx = sidx
				if !ok {
					vrow, err = decodeVersionedRow(valueData, numCols)
					if err != nil {
						iter.Close()
						return nil, nil, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, err)
					}
				}
				if !vrow.Version.isVisibleAt(queryTime) {
					continue
				}
				fullRow := vrow.Data
				if stmt.Where != nil {
					matched, err := evaluateWhere(cat, fullRow, table.Columns, stmt.Where, args)
					if err != nil {
						iter.Close()
						return nil, nil, err
					}
					if !matched {
						continue
					}
				}
				selectedRow, err := cat.projectSelectedRow(fullRow, selectCols, stmt, table, args, hasWindowFuncs)
				if err != nil {
					iter.Close()
					return nil, nil, err
				}
				if narrow {
					for i, v := range selectedRow {
						selectedRow[i] = detachValue(v)
					}
				}
				stop := keep(selectedRow, fullRow)
				if hasWindowFuncs && sorted == nil {
					if narrow {
						windowFullRows = append(windowFullRows, detachRow(fullRow, windowKeep))
					} else {
						fullRowCopy := make([]interface{}, len(fullRow))
						copy(fullRowCopy, fullRow)
						windowFullRows = append(windowFullRows, fullRowCopy)
					}
				}
				if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
					break
				}
				if top == nil && dist == nil && !narrow {
					rowIdx++ // the decoded row is kept; top-N, DISTINCT and narrow projections copy what they keep
				}
			}
			iter.Close()
		} else {
			type kvPair struct {
				key   string
				value []byte
			}
			totalSize := 0
			for _, tree := range trees {
				totalSize += tree.Size()
			}
			if !hasPending && !(canParallel && totalSize >= parallelThreshold) {
				// A partitioned table without the transaction's writes:
				// its partitions are read in order, each in key order, and
				// a LIMIT stops the read (every partition was read first:
				// LIMIT 5 of 200,000 rows took 45 ms).
				done := false
				for _, tree := range trees {
					if done {
						break
					}
					iter, err := tree.Scan(nil, nil)
					if err != nil {
						return nil, nil, fmt.Errorf("select: failed to scan table %s: %w", table.Name, err)
					}
					for iter.HasNext() {
						if cc.canceled() {
							iter.Close()
							return nil, nil, cc.err()
						}
						_, valueData, err := iter.NextString()
						if err != nil {
							iter.Close()
							return nil, nil, fmt.Errorf("select: failed to read table %s: %w", table.Name, err)
						}
						selectedRow, fullRow, ok, err := cat.filterAndProjectRow(valueData, table, stmt, selectCols, args, queryTime, hasWindowFuncs, readCols)
						if err != nil {
							iter.Close()
							return nil, nil, err
						}
						if !ok {
							continue
						}
						stop := keep(selectedRow, fullRow)
						if hasWindowFuncs && sorted == nil {
							fullRowCopy := make([]interface{}, len(fullRow))
							copy(fullRowCopy, fullRow)
							windowFullRows = append(windowFullRows, fullRowCopy)
						}
						if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
							done = true
							break
						}
					}
					iter.Close()
				}
				goto scanned
			}
			pairs := make([]kvPair, 0, totalSize)
			seen := make(map[string]int, totalSize)
			// A key in more than one partition tree (a keyless row an UPDATE
			// moved leaves its tombstone behind): every position.
			var dups map[string][]int

			for _, tree := range trees {
				iter, err := tree.Scan(nil, nil)
				if err != nil {
					return nil, nil, fmt.Errorf("select: failed to scan table %s: %w", table.Name, err)
				}
				for iter.HasNext() {
					if cc.canceled() {
						iter.Close()
						return nil, nil, cc.err()
					}
					k, valueData, err := iter.NextString()
					if err != nil {
						iter.Close()
						return nil, nil, fmt.Errorf("select: failed to read table %s: %w", table.Name, err)
					}
					pairs = append(pairs, kvPair{k, valueData})
					if prev, dup := seen[k]; dup {
						if dups == nil {
							dups = map[string][]int{}
						}
						if len(dups[k]) == 0 {
							dups[k] = []int{prev}
						}
						dups[k] = append(dups[k], len(pairs)-1)
					}
					seen[k] = len(pairs) - 1
				}
				iter.Close()
			}

			// Read-your-writes: overlay buffered writes (INSERT, UPDATE, DELETE).
			if hasPending {
				added := false
				maps := ts.pendingWriteMapsFor(table)
				var final map[string][]byte
				if len(maps) > 1 {
					// A key written in two partitions (a row moved): a live
					// row wins over the tombstone it left; otherwise the row
					// was deleted.
					final = map[string][]byte{}
					for _, m := range maps {
						for _, pw := range m.all() {
							k := string(pw.Key)
							if cur, ok := final[k]; !ok || !storedRowLive(cur, len(table.Columns)) {
								final[k] = pw.Value
							}
						}
					}
				}
				for _, m := range maps {
					for _, pw := range m.all() {
						k := string(pw.Key)
						value := pw.Value
						if final != nil {
							value = final[k]
						}
						if idx, ok := seen[k]; ok {
							pairs[idx].value = value
							for _, j := range dups[k] {
								if j != idx {
									pairs[j].value = nil // the key's other copies
								}
							}
						} else {
							pairs = append(pairs, kvPair{k, value})
							seen[k] = len(pairs) - 1
							added = true
						}
					}
				}
				// Rows the transaction inserted come in key order with the
				// others, as InnoDB returns an unordered scan: they were
				// appended in map order, so `SELECT id FROM t` inside a
				// transaction returned 4,1,2,3 (Redmine's default data built
				// its workflows in that order).
				if added {
					sort.Slice(pairs, func(i, j int) bool { return pairs[i].key < pairs[j].key })
				}
			}

			if dups != nil && hasPending {
				kept := pairs[:0]
				for _, p := range pairs {
					if p.value != nil {
						kept = append(kept, p)
					}
				}
				pairs = kept
			}
			canParallel = canParallel && len(pairs) >= parallelThreshold

			if canParallel {
				values := make([][]byte, len(pairs))
				for i, p := range pairs {
					values[i] = p.value
				}
				// Workers decode/filter/project their chunks; the first error
				// (decode, WHERE eval, or projection) fails the whole query
				// instead of being silently dropped.
				var workerErrMu sync.Mutex
				var workerErr error
				lend := cat.lendSubqueryCache()
				results := parallel.ParallelSelectRows(values, parallelWorkers, parallelThreshold,
					func(chunk [][]byte) [][]interface{} {
						defer lend()()
						chunkRows, _, err := cat.processRowChunk(chunk, table, selectCols, stmt, args, queryTime, false)
						if err != nil {
							workerErrMu.Lock()
							if workerErr == nil {
								workerErr = err
							}
							workerErrMu.Unlock()
							return nil
						}
						return chunkRows
					})
				if workerErr != nil {
					return nil, nil, workerErr
				}
				rows = append(rows, results...)
			} else {
				if cap(rows) == 0 {
					rows = make([][]interface{}, 0, len(pairs))
				}
				if hasWindowFuncs && sorted == nil && cap(windowFullRows) == 0 {
					windowFullRows = make([][]interface{}, 0, len(pairs))
				}
				for _, p := range pairs {
					selectedRow, fullRow, ok, err := cat.filterAndProjectRow(p.value, table, stmt, selectCols, args, queryTime, hasWindowFuncs, readCols)
					if err != nil {
						return nil, nil, err
					}
					if !ok {
						continue
					}
					stop := keep(selectedRow, fullRow)
					if hasWindowFuncs && sorted == nil {
						fullRowCopy := make([]interface{}, len(fullRow))
						copy(fullRowCopy, fullRow)
						windowFullRows = append(windowFullRows, fullRowCopy)
					}
					if stop || (earlyLimit > 0 && len(rows) >= earlyLimit) {
						break
					}
				}
			}
		}
	}
scanned:

	for _, next := range chain {
		if sorted == nil || streamErr != nil {
			break
		}
		streamErr = sorted.finish(func(row []interface{}) (bool, error) {
			if cc.canceled() {
				return true, cc.err()
			}
			return false, next.add(row)
		})
		sorted = next
	}
	if sorted != nil && streamErr == nil {
		streamErr = sorted.finish(func(row []interface{}) (bool, error) {
			if cc.canceled() {
				return true, cc.err()
			}
			return stream.add(row)
		})
	}
	if stream != nil {
		if streamErr == nil {
			streamErr = stream.flush()
		}
		return nil, nil, streamErr
	}
	if streamErr != nil {
		return nil, nil, streamErr
	}
	if top != nil {
		rows = top.rows()
	}
	return rows, windowFullRows, nil
}

// multiGetter reads many keys of a tree at once (btree.BTree.GetMany).
type multiGetter interface {
	GetMany(keys []string) ([][]byte, error)
}

// filterAndProjectRow decodes a versioned row, checks visibility at queryTime,
// evaluates the WHERE clause, and projects the selected columns.
// Returns (selectedRow, fullRow, ok, err) where:
//   - selectedRow is the projected row to append to results
//   - fullRow is the decoded row data (for window function tracking)
//   - ok=true means the row passed visibility and WHERE filters and should be kept
//   - err is non-nil for decode failures and WHERE/projection evaluation errors
//     (invisible/unmatched rows return ok=false with a nil error)
//
// This consolidates the decode → visibility → WHERE → project pattern used
// across index scans, MV scans, and B-tree sequential scans.
func (cat *Catalog) filterAndProjectRow(valueData []byte, table *TableDef, stmt *query.SelectStmt, selectCols []selectColInfo, args []interface{}, queryTime time.Time, hasWindowFuncs bool, need []bool) (selectedRow []interface{}, fullRow []interface{}, ok bool, err error) {
	var vrow VersionedRow
	decoded := false
	if need != nil && len(valueData) > 2 && valueData[0] == '{' {
		// Only the columns the statement reads (catalog_scan_columns.go).
		vrow, _, decoded = decodeVersionedRowColumns(valueData, len(table.Columns), make([]interface{}, len(table.Columns)), nil, 0, need)
	}
	if !decoded {
		if vrow, err = decodeVersionedRow(valueData, len(table.Columns)); err != nil {
			return nil, nil, false, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, err)
		}
	}
	if !vrow.Version.isVisibleAt(queryTime) {
		return nil, nil, false, nil
	}
	fullRow = vrow.Data
	if stmt.Where != nil {
		matched, err := evaluateWhere(cat, fullRow, table.Columns, stmt.Where, args)
		if err != nil {
			return nil, nil, false, err
		}
		if !matched {
			return nil, nil, false, nil
		}
	}
	selectedRow, err = cat.projectSelectedRow(fullRow, selectCols, stmt, table, args, hasWindowFuncs)
	if err != nil {
		return nil, nil, false, err
	}
	return selectedRow, fullRow, true, nil
}

// effectiveTableDataForWhere is getEffectiveTableData restricted to the
// rows an index or the primary key gives for stmt's WHERE (the WHERE is
// still applied to each by the caller); ok is false when the WHERE has no
// usable shape. GROUP BY and general aggregates read the whole table
// otherwise: SELECT k % 10, COUNT(*) ... WHERE id BETWEEN ... took 270 ms
// on 100,000 rows.
func (c *Catalog) effectiveTableDataForWhere(table *TableDef, stmt *query.SelectStmt, args []interface{}) (map[string][]byte, bool, error) {
	if stmt.Where == nil || stmt.AsOf != nil || table.Type == "foreign" {
		return nil, false, nil
	}
	// A partitioned table's rows are in its partition trees (read only
	// while the transaction has no writes to them: those are keyed by
	// partition tree).
	var trees []btree.TreeStore
	if table.Partition != nil {
		ts := c.getCurrentTxn()
		for _, name := range table.getPartitionTreeNames() {
			if ts != nil && ts.pendingLen() > 0 {
				if _, has := ts.getPendingWriteMap()[name]; has {
					return nil, false, nil
				}
			}
			if t, ok := c.tableTrees[name]; ok {
				trees = append(trees, c.tableTreeForRead(name, t))
			}
		}
	} else {
		tree, exists := c.tableTrees[table.Name]
		if !exists {
			return nil, false, nil
		}
		trees = []btree.TreeStore{c.tableTreeForRead(table.Name, tree)}
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	keys, useIndex, err := c.useIndexForQueryWithArgs(table.Name, stmt.Where, args, alias)
	if err != nil || !useIndex {
		return nil, false, err
	}
	var pending *pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		pending = ts.getPendingWriteMap()[table.Name]
	}
	result := make(map[string][]byte, len(keys))
	for _, k := range keys {
		var value []byte
		var err error
		for _, tree := range trees {
			// A moved keyless row's tombstone may share its key.
			if value, err = tree.Get([]byte(k)); err == nil && (len(trees) == 1 || storedRowLive(value, len(table.Columns))) {
				break
			}
		}
		if pw, ok := pending.get(k); ok {
			value, err = pw.Value, nil
		}
		if err != nil || value == nil {
			continue
		}
		if bytesContainDeletedAt(value) {
			vrow, decErr := decodeVersionedRow(value, len(table.Columns))
			if decErr != nil {
				return nil, false, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, decErr)
			}
			if vrow.Version.DeletedAt > 0 {
				continue
			}
		}
		result[k] = value
	}
	return result, true, nil
}

// getEffectiveTableData returns all live rows for a table as a map of key to
// versioned row data, merging committed B-tree data with pending buffered
// writes for read-your-writes visibility.
func (c *Catalog) getEffectiveTableData(table *TableDef) (map[string][]byte, error) {
	cc := c.newCancelCheck()
	result := make(map[string][]byte)
	// Propagate tree-resolution failures (e.g. FDW open/scan errors for
	// foreign tables) instead of silently reading an empty table: both
	// callers already propagate, and the plain SELECT path reports the same
	// failure, so swallowing it here made aggregates and joins over a
	// failing foreign table return empty results with no error.
	trees, err := c.getTableTreesForScan(table)
	if err != nil {
		return nil, err
	}
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return nil, fmt.Errorf("select: failed to scan join table %s: %w", table.Name, err)
		}
		for iter.HasNext() {
			if cc.canceled() {
				iter.Close()
				return nil, cc.err()
			}
			k, valueData, err := iter.NextString()
			if err != nil {
				iter.Close()
				return nil, fmt.Errorf("select: failed to read join table %s: %w", table.Name, err)
			}
			if !bytesContainDeletedAt(valueData) {
				result[k] = valueData
				continue
			}
			vrow, err := decodeVersionedRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return nil, fmt.Errorf("select: failed to decode row in join table %s: %w", table.Name, err)
			}
			if vrow.Version.DeletedAt == 0 {
				result[k] = valueData
			}
		}
		iter.Close()
	}
	if ts := c.getCurrentTxn(); ts != nil {
		// Use the accessor: after exactly one buffered write the map is
		// deliberately still nil (appendPendingWriteTs materializes it only
		// from the second write on), so reading the raw field here silently
		// skipped read-your-writes for aggregates and joins.
		for k, pw := range ts.pendingRowWrites(table) {
			vrow, err := decodeVersionedRow(pw.Value, len(table.Columns))
			if err != nil {
				return nil, fmt.Errorf("select: failed to decode pending row in join table %s: %w", table.Name, err)
			}
			if vrow.Version.DeletedAt > 0 {
				delete(result, k)
			} else {
				result[k] = pw.Value
			}
		}
	}
	return result, nil
}

// notAnOrdinal keeps a select item that is a number literal from being
// read as a position again once it replaced `GROUP BY n` / `ORDER BY n`:
// SELECT 5 FROM t ORDER BY 1 became ORDER BY 5, "position 5 is not in
// select list". The constant n + 0 sorts and groups the same.
func notAnOrdinal(e query.Expression) query.Expression {
	if nl, ok := e.(*query.NumberLiteral); ok {
		return &query.BinaryExpr{Left: nl, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0"}}
	}
	return e
}

// starBefore reports whether a star comes before item i of a select list.
// MySQL counts ORDER BY positions over the columns after star expansion,
// so a position past a star names no written item: SELECT *, 1 FROM t
// ORDER BY 2 sorts by t's second column, not by the constant 1 (#95). Such
// a position stays the number n, which the sort paths resolve over the
// result columns, as they do for a position naming a star.
func starBefore(cols []query.Expression, i int) bool {
	for _, col := range cols[:i] {
		if ae, ok := col.(*query.AliasExpr); ok {
			col = ae.Expr
		}
		if _, ok := col.(*query.StarExpr); ok {
			return true
		}
	}
	return false
}

// resolvePositionalRefs resolves GROUP BY / ORDER BY positions and the
// select aliases inside ORDER BY expressions. sourceHas reports the names
// known to be source columns, which ORDER BY expressions read before an
// alias of that name (orderByExprAliases, #63); nil: none are known.
func resolvePositionalRefs(stmt *query.SelectStmt, starHas starColumnFunc, sourceHas func(string) bool) *query.SelectStmt {
	if stmt == nil {
		return stmt
	}

	modified := false

	// Resolve GROUP BY positional references
	var newGroupBy []query.Expression
	if len(stmt.GroupBy) > 0 {
		newGroupBy = make([]query.Expression, len(stmt.GroupBy))
		for i, gb := range stmt.GroupBy {
			if nl, ok := gb.(*query.NumberLiteral); ok {
				pos := int(nl.Value)
				if pos >= 1 && pos <= len(stmt.Columns) {
					// Replace with the SELECT column expression (unwrap alias if present)
					col := stmt.Columns[pos-1]
					if ae, ok := col.(*query.AliasExpr); ok {
						col = ae.Expr
					}
					// A bare "*" select item is not a valid GROUP BY
					// expression (mirrors the ORDER BY guard): keep the
					// ordinal literal so the grouped path resolves it
					// against the expanded output columns — MySQL groups
					// SELECT * ... GROUP BY 1 by the first table column.
					if _, isStar := col.(*query.StarExpr); !isStar {
						newGroupBy[i] = notAnOrdinal(col)
						modified = true
						continue
					}
				}
			}
			if len(stmt.Joins) > 0 {
				if col := selectColumnNamed(stmt, gb, starHas); col != nil {
					newGroupBy[i] = col
					modified = true
					continue
				}
			}
			newGroupBy[i] = gb
		}
	}

	// Resolve ORDER BY positional references
	var newOrderBy []*query.OrderByExpr
	if len(stmt.OrderBy) > 0 {
		newOrderBy = make([]*query.OrderByExpr, len(stmt.OrderBy))
		for i, ob := range stmt.OrderBy {
			if nl, ok := ob.Expr.(*query.NumberLiteral); ok {
				pos := int(nl.Value)
				if pos >= 1 && pos <= len(stmt.Columns) && !starBefore(stmt.Columns, pos-1) {
					col := stmt.Columns[pos-1]
					var expr query.Expression
					if ae, ok := col.(*query.AliasExpr); ok {
						expr = ae.Expr
					} else {
						expr = col
					}
					// A bare "*" select item is not a sortable expression:
					// substituting it makes later evaluation fail with
					// "invalid use of star expression". Keep the ordinal
					// literal instead; applyOrderBy's positional resolution
					// then sorts by the output column at that position (a
					// SELECT * row is laid out in table column order), which
					// is what MySQL does for SELECT * ... ORDER BY 1.
					if _, isStar := expr.(*query.StarExpr); !isStar {
						newOrderBy[i] = &query.OrderByExpr{Expr: notAnOrdinal(expr), Desc: ob.Desc, NullsFirst: ob.NullsFirst, NullsSpecified: ob.NullsSpecified}
						modified = true
						continue
					}
				}
			}
			if expr, changed := substituteSelectAliases(ob.Expr, orderByExprAliases(stmt, sourceHas)); changed {
				newOrderBy[i] = &query.OrderByExpr{Expr: expr, Desc: ob.Desc, NullsFirst: ob.NullsFirst, NullsSpecified: ob.NullsSpecified}
				modified = true
				continue
			}
			// MySQL finds an ORDER BY name among the select items first:
			// `SELECT a.name ... FROM t a LEFT JOIN t b ... ORDER BY name`
			// sorts by a.name, though b has a name too (Matomo's action
			// reports failed with "Column 'name' is ambiguous").
			// An expression aliased by the name comes first (#96): the sort
			// paths find it by name (aliasesExpression).
			if len(stmt.Joins) > 0 && !aliasesExpressionNamed(stmt, ob.Expr) {
				if col := selectColumnNamed(stmt, ob.Expr, starHas); col != nil {
					newOrderBy[i] = &query.OrderByExpr{Expr: col, Desc: ob.Desc, NullsFirst: ob.NullsFirst, NullsSpecified: ob.NullsSpecified}
					modified = true
					continue
				}
			}
			newOrderBy[i] = ob
		}
	}

	if !modified {
		return stmt
	}

	// Return a shallow copy with resolved references
	result := *stmt
	if newGroupBy != nil {
		result.GroupBy = newGroupBy
	}
	if newOrderBy != nil {
		result.OrderBy = newOrderBy
	}
	return &result
}

// selectColumnNamed returns the qualified column reference of the SELECT
// list that an unqualified GROUP BY or ORDER BY name in a join means, or
// nil. MySQL
// finds a GROUP BY name among the select items too, so `SELECT ag.id ...
// FROM pa JOIN ag ... GROUP BY id` groups by ag.id although both tables
// have an id column (PrestaShop's product page); the engine failed with
// "ambiguous column name".
//
// A qualified star counts as its table's columns: `SELECT assets.* FROM
// assets JOIN status_labels ... ORDER BY id` sorts by assets.id in MySQL
// (Snipe-IT's asset list failed with "Column 'id' is ambiguous").
// starHas reports whether a star's table has the column (nil: none do).
func selectColumnNamed(stmt *query.SelectStmt, gb query.Expression, starHas starColumnFunc) query.Expression {
	id, ok := gb.(*query.Identifier)
	if !ok || strings.Contains(id.Name, ".") {
		return nil
	}
	var found *query.QualifiedIdentifier
	for _, col := range stmt.Columns {
		if star, ok := col.(*query.StarExpr); ok {
			if star.Table == "" {
				return nil // every table's columns: MySQL reports the ambiguity
			}
			if starHas == nil || !starHas(star.Table, id.Name) {
				continue
			}
			if found != nil && !strings.EqualFold(found.Table, star.Table) {
				return nil
			}
			found = &query.QualifiedIdentifier{Table: star.Table, Column: id.Name}
			continue
		}
		if ae, ok := col.(*query.AliasExpr); ok {
			if !strings.EqualFold(ae.Alias, id.Name) {
				continue
			}
			col = ae.Expr
		}
		q, ok := col.(*query.QualifiedIdentifier)
		if !ok || !strings.EqualFold(q.Column, id.Name) {
			continue
		}
		if found != nil && !(strings.EqualFold(found.Table, q.Table)) {
			return nil // two different columns of that name
		}
		found = q
	}
	if found == nil {
		return nil
	}
	return found
}

// aliasesExpressionNamed reports whether e is a bare name a select item
// of stmt aliasing an expression other than a column reference has
// (SELECT a.*, -a.w AS v ... ORDER BY v): MySQL binds a bare ORDER BY
// name to that item before any column of the name (#96).
func aliasesExpressionNamed(stmt *query.SelectStmt, e query.Expression) bool {
	id, ok := e.(*query.Identifier)
	if !ok || strings.Contains(id.Name, ".") {
		return false
	}
	for _, col := range stmt.Columns {
		ae, ok := col.(*query.AliasExpr)
		if !ok || !strings.EqualFold(ae.Alias, id.Name) {
			continue
		}
		switch ae.Expr.(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			continue
		}
		return true
	}
	return false
}

// starColumnFunc reports whether the table a qualified star names has a
// column.
type starColumnFunc func(qualifier, column string) bool

// starColumnLookup returns a starColumnFunc over the base tables of stmt's
// FROM and JOINs, or nil when the select list has no qualified star.
// Derived tables, views and CTEs are not looked into.
func (c *Catalog) starColumnLookup(stmt *query.SelectStmt) starColumnFunc {
	if len(stmt.Joins) == 0 {
		return nil
	}
	hasStar := false
	for _, col := range stmt.Columns {
		if s, ok := col.(*query.StarExpr); ok && s.Table != "" {
			hasStar = true
			break
		}
	}
	if !hasStar {
		return nil
	}
	return func(qualifier, column string) bool {
		refs := []*query.TableRef{stmt.From}
		for _, j := range stmt.Joins {
			refs = append(refs, j.Table)
		}
		for _, r := range refs {
			if r == nil || r.Subquery != nil || r.SubqueryStmt != nil || r.JoinGroup != nil || r.JSONTable != nil {
				continue
			}
			name := r.Alias
			if name == "" {
				name = r.Name
			}
			if !strings.EqualFold(name, qualifier) {
				continue
			}
			if _, isCTE := c.lookupCTEResult(r.Name); isCTE {
				return false
			}
			def, err := c.getTableLocked(r.Name)
			if err != nil {
				return false
			}
			for _, col := range def.Columns {
				if strings.EqualFold(col.Name, column) && !col.Hidden && !col.Invisible {
					return true
				}
			}
			return false
		}
		return false
	}
}

// selectAliases maps each lower-cased SELECT alias to its expression.
func selectAliases(stmt *query.SelectStmt) map[string]query.Expression {
	var aliases map[string]query.Expression
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			if aliases == nil {
				aliases = make(map[string]query.Expression)
			}
			aliases[toLowerFast(ae.Alias)] = ae.Expr
		}
	}
	return aliases
}

// substituteSelectAliases replaces SELECT aliases inside an ORDER BY
// expression (ORDER BY total * -1 with total aliasing SUM(v)) by the aliased
// expressions, as MySQL resolves them. A bare alias is left alone: the
// ORDER BY resolvers match it to its result column by name. Aggregate
// arguments are not searched; unsupported node types are returned as is and
// fail with "column not found".
func substituteSelectAliases(expr query.Expression, aliases map[string]query.Expression) (query.Expression, bool) {
	if len(aliases) == 0 {
		return expr, false
	}
	if _, bare := expr.(*query.Identifier); bare {
		return expr, false
	}
	out := substituteAliasesIn(expr, aliases)
	return out, out != expr
}

func substituteAliasesIn(expr query.Expression, aliases map[string]query.Expression) query.Expression {
	sub := func(e query.Expression) query.Expression { return substituteAliasesIn(e, aliases) }
	switch e := expr.(type) {
	case *query.Identifier:
		if a, ok := aliases[toLowerFast(e.Name)]; ok {
			return a
		}
	case *query.BinaryExpr:
		l, r := sub(e.Left), sub(e.Right)
		if l != e.Left || r != e.Right {
			return &query.BinaryExpr{Left: l, Operator: e.Operator, Right: r}
		}
	case *query.UnaryExpr:
		if in := sub(e.Expr); in != e.Expr {
			return &query.UnaryExpr{Operator: e.Operator, Expr: in}
		}
	case *query.CastExpr:
		if in := sub(e.Expr); in != e.Expr {
			cp := *e
			cp.Expr = in
			return &cp
		}
	case *query.IsNullExpr:
		if in := sub(e.Expr); in != e.Expr {
			return &query.IsNullExpr{Expr: in, Not: e.Not}
		}
	case *query.FunctionCall:
		if isAggregateCall(e) {
			return e
		}
		changed := false
		args := make([]query.Expression, len(e.Args))
		for i, a := range e.Args {
			args[i] = sub(a)
			changed = changed || args[i] != a
		}
		if changed {
			cp := *e
			cp.Args = args
			return &cp
		}
	case *query.RowExpr:
		return query.MapRow(e, sub)
	case *query.InExpr:
		changed := false
		cp := &query.InExpr{Expr: sub(e.Expr), Not: e.Not, Subquery: e.Subquery, Compare: e.Compare, All: e.All, List: make([]query.Expression, len(e.List))}
		changed = cp.Expr != e.Expr
		for i, item := range e.List {
			cp.List[i] = sub(item)
			changed = changed || cp.List[i] != item
		}
		if changed {
			return cp
		}
	case *query.BetweenExpr:
		cp := &query.BetweenExpr{Expr: sub(e.Expr), Lower: sub(e.Lower), Upper: sub(e.Upper), Not: e.Not}
		if cp.Expr != e.Expr || cp.Lower != e.Lower || cp.Upper != e.Upper {
			return cp
		}
	case *query.LikeExpr:
		cp := &query.LikeExpr{Expr: sub(e.Expr), Pattern: sub(e.Pattern), Not: e.Not, Escape: e.Escape}
		if cp.Expr != e.Expr || cp.Pattern != e.Pattern {
			return cp
		}
	case *query.CaseExpr:
		changed := false
		cp := &query.CaseExpr{Expr: sub(e.Expr), Else: sub(e.Else), Whens: make([]*query.WhenClause, len(e.Whens))}
		changed = cp.Expr != e.Expr || cp.Else != e.Else
		for i, w := range e.Whens {
			cp.Whens[i] = &query.WhenClause{Condition: sub(w.Condition), Result: sub(w.Result)}
			changed = changed || cp.Whens[i].Condition != w.Condition || cp.Whens[i].Result != w.Result
		}
		if changed {
			return cp
		}
	}
	return expr
}

// outerUnqualifiedKey marks, in the innerTables map, an unqualified column
// name that resolves to the outer row (see outerUnqualifiedNames).
const outerUnqualifiedKey = "\x00outer:"

// outerAmbiguousKey marks, in the innerTables map, an unqualified column
// name that two or more outer columns have, at the first scope that has
// it: outerAmbiguousKey + clause + "\x00" + name. outerAmbiguousKey + "*"
// says the level has one.
const outerAmbiguousKey = "\x00ambiguous:"

// outerNestedKey carries, in the innerTables map, a key of the two kinds
// above for a query nested in the one being resolved: outerNestedKey + the
// nested query's identity (nestedQueryID) + "\x00" + key. The nested
// query's resolution (resolveOuterRefsInNestedQuery) takes its own.
const outerNestedKey = "\x00nested:"

// outerResolutionClauses are the clauses outerUnqualifiedNames reads, in
// the order MySQL resolves them (field list before WHERE, ...), named as
// its 1052 message names them.
var outerResolutionClauses = []string{"field list", "where clause", "on clause", "group statement", "having clause", "order clause"}

func nestedQueryID(q *query.SelectStmt) string { return fmt.Sprintf("%p", q) }

// outerLevelKey is the innerTables key of an unqualified name found at a
// query's level: substituted from the outer row (clause ""), or ambiguous
// in clause.
func outerLevelKey(name, clause string) string {
	if clause == "" {
		return outerUnqualifiedKey + name
	}
	return outerAmbiguousKey + clause + "\x00" + name
}

// resolveOuterRefsForSubquery resolves a correlated subquery's references to
// the outer row: qualified ones (outer.col), and unqualified names that no
// table of the subquery (or of a query between it and the name) has but
// exactly one outer column does, as MySQL does. Unqualified outer names used
// to fail with "column not found". Callers hold c.mu.
func (c *Catalog) resolveOuterRefsForSubquery(subquery *query.SelectStmt, outerRow []interface{}, outerColumns []ColumnDef) *query.SelectStmt {
	return resolveOuterRefsInQueryScopedWith(subquery, outerRow, outerColumns, c.outerUnqualifiedNames(subquery, outerColumns), c.qualifiedOuterKeys)
}

// queryScopeColumns returns the lower-cased names a query's unqualified
// column references can read without leaving it: its FROM/JOIN sources'
// columns and its SELECT aliases. ok is false when a source's columns
// cannot be determined.
func (c *Catalog) queryScopeColumns(q *query.SelectStmt) (map[string]bool, bool) {
	inner := map[string]bool{}
	addSource := func(ref *query.TableRef) bool {
		if ref == nil {
			return false
		}
		if ref.JSONTable != nil {
			for _, n := range ref.JSONTable.Names() {
				inner[toLowerFast(n)] = true // its COLUMNS, nested ones too
			}
			return true
		}
		if ref.Subquery == nil && ref.SubqueryStmt == nil {
			if view, ok := c.viewNamed(ref.Name); ok {
				names, ok := derivedSelectColumnNames(view)
				if !ok {
					return false
				}
				for _, n := range names {
					inner[toLowerFast(n)] = true
				}
				return true
			}
		}
		def, ok := c.resolveJoinTableDef(ref)
		if !ok || def == nil {
			return false
		}
		for _, col := range def.Columns {
			inner[toLowerFast(col.Name)] = true
		}
		return true
	}
	// A subquery without FROM (`SET id = (SELECT MAX(id) + 1)`, OpenEMR's
	// phpGACL) reads only outer columns.
	if q.From != nil && !addSource(q.From) {
		return nil, false
	}
	for _, j := range q.Joins {
		if j == nil || !addSource(j.Table) {
			return nil, false
		}
	}
	for _, col := range q.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			inner[toLowerFast(ae.Alias)] = true
		}
	}
	return inner, true
}

// queryClauseExprs returns q's expressions per clause of
// outerResolutionClauses.
func queryClauseExprs(q *query.SelectStmt) [][]query.Expression {
	exprs := make([][]query.Expression, len(outerResolutionClauses))
	exprs[0] = q.Columns
	exprs[1] = []query.Expression{q.Where}
	for _, j := range q.Joins {
		if j != nil {
			exprs[2] = append(exprs[2], j.Condition)
		}
	}
	exprs[3] = q.GroupBy
	exprs[4] = []query.Expression{q.Having}
	for _, ob := range q.OrderBy {
		if ob != nil {
			exprs[5] = append(exprs[5], ob.Expr)
		}
	}
	return exprs
}

// outerUnqualifiedNames returns the unqualified column names of subquery
// that belong to the outer query, in the nearest scope rule MySQL applies
// (https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html): no
// FROM/JOIN source of the subquery has the column and it is not one of the
// subquery's SELECT aliases. A name exactly one outer column has maps to "";
// a name two or more have maps to the clause it is in (1052, ambiguous).
// Names of queries nested in the subquery (scalar, IN and EXISTS
// subqueries, at any depth) are found the same way, skipping the names any
// query between them and the outer one has, and keyed outerNestedKey +
// nestedQueryID + "\x00" + name. It returns nil when a source's columns of
// the subquery cannot be determined, so nothing is guessed (a nested
// query's unknown source leaves that query and those inside it alone).
func (c *Catalog) outerUnqualifiedNames(subquery *query.SelectStmt, outerColumns []ColumnDef) map[string]string {
	if subquery == nil || len(outerColumns) == 0 {
		return nil
	}
	outerCount := map[string]int{}
	for _, col := range outerColumns {
		outerCount[toLowerFast(col.Name)]++
	}
	var names map[string]string
	var scan func(q *query.SelectStmt, prefix string, blocked map[string]bool) bool
	scan = func(q *query.SelectStmt, prefix string, blocked map[string]bool) bool {
		inner, ok := c.queryScopeColumns(q)
		if !ok {
			if readsScopeNames(q) {
				return false
			}
			// Nothing in q itself reads its sources' columns (the
			// SELECT * FROM (... UNION ...) an expression subquery with
			// a set operation is parsed into, whose branch columns may
			// be literals): its derived tables are still scanned.
			inner = map[string]bool{}
		}
		clauses := queryClauseExprs(q)
		for i, exprs := range clauses {
			for _, e := range exprs {
				for _, name := range unqualifiedColumnNames(e) {
					lower := toLowerFast(name)
					n := outerCount[lower]
					if inner[lower] || blocked[lower] || n == 0 {
						continue
					}
					if names == nil {
						names = map[string]string{}
					}
					if _, seen := names[prefix+lower]; seen {
						continue
					}
					if n == 1 {
						names[prefix+lower] = ""
					} else {
						names[prefix+lower] = outerResolutionClauses[i]
					}
				}
			}
		}
		// A JSON_TABLE document may read an outer column by its bare name
		// (JSON_TABLE(doc, ...) in a subquery of the table holding doc).
		// Names two outer columns have are left alone.
		for _, ref := range append([]*query.TableRef{q.From}, joinTables(q)...) {
			if ref == nil || ref.JSONTable == nil || ref.JSONTable.Expr == nil {
				continue
			}
			for _, name := range unqualifiedColumnNames(ref.JSONTable.Expr) {
				lower := toLowerFast(name)
				if inner[lower] || blocked[lower] || outerCount[lower] != 1 {
					continue
				}
				if names == nil {
					names = map[string]string{}
				}
				if _, seen := names[prefix+lower]; !seen {
					names[prefix+lower] = ""
				}
			}
		}
		childBlocked := make(map[string]bool, len(blocked)+len(inner))
		for k := range blocked {
			childBlocked[k] = true
		}
		for k := range inner {
			childBlocked[k] = true
		}
		for _, exprs := range clauses {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					scan(nested, outerNestedKey+nestedQueryID(nested)+"\x00", childBlocked)
				}
			}
		}
		// A derived table does not see the sources of the query whose FROM
		// holds it (LATERAL ones do): its names skip only what the queries
		// further out have.
		for _, d := range derivedQueriesOf(q) {
			derivedBlocked := blocked
			if d.lateral {
				derivedBlocked = childBlocked
			}
			scan(d.q, outerNestedKey+nestedQueryID(d.q)+"\x00", derivedBlocked)
		}
		return true
	}
	if !scan(subquery, "", nil) {
		return nil
	}
	return names
}

// readsScopeNames reports whether q's own clauses hold an unqualified
// column name or a nested expression query (whose names q's sources
// would block).
func readsScopeNames(q *query.SelectStmt) bool {
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			if len(unqualifiedColumnNames(e)) > 0 || len(nestedQueriesOf(e)) > 0 {
				return true
			}
		}
	}
	return false
}

// nestedQueriesOf lists the queries nested in expr that
// resolveOuterRefsInExpr reaches (scalar, IN and EXISTS subqueries), not
// those nested in them.
func nestedQueriesOf(expr query.Expression) []*query.SelectStmt {
	var out []*query.SelectStmt
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		switch x := e.(type) {
		case nil:
		case *query.SubqueryExpr:
			if x.Query != nil {
				out = append(out, x.Query)
			}
		case *query.ExistsExpr:
			if x.Subquery != nil {
				out = append(out, x.Subquery)
			}
		case *query.InExpr:
			walk(x.Expr)
			for _, item := range x.List {
				walk(item)
			}
			if x.Subquery != nil {
				out = append(out, x.Subquery)
			}
		case *query.AliasExpr:
			walk(x.Expr)
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.FunctionCall:
			for _, a := range x.Args {
				walk(a)
			}
			for _, ob := range x.OrderBy {
				if ob != nil {
					walk(ob.Expr)
				}
			}
			walk(x.Filter)
		case *query.RowExpr:
			for _, item := range x.Items {
				walk(item)
			}
		case *query.BetweenExpr:
			walk(x.Expr)
			walk(x.Lower)
			walk(x.Upper)
		case *query.LikeExpr:
			walk(x.Expr)
			walk(x.Pattern)
			walk(x.Escape)
		case *query.IsNullExpr:
			walk(x.Expr)
		case *query.CastExpr:
			walk(x.Expr)
		case *query.UserVarAssign:
			walk(x.Value)
		case *query.CaseExpr:
			walk(x.Expr)
			for _, w := range x.Whens {
				walk(w.Condition)
				walk(w.Result)
			}
			walk(x.Else)
		}
	}
	walk(expr)
	return out
}

// derivedQuery is the query of a derived table among a query's FROM and
// JOIN sources (each SELECT of a set operation's one by one).
type derivedQuery struct {
	q       *query.SelectStmt
	lateral bool
}

// derivedQueriesOf lists q's derived tables' queries, whose outer
// references MySQL (8.0.14 and later) resolves from the queries enclosing
// q: FROM (SELECT ... WHERE b.aid = a.id) d inside a subquery of a's query,
// and the set operation an expression subquery holding UNION is parsed
// into (SELECT * FROM (... UNION ...)). Not those of WITH bodies.
func derivedQueriesOf(q *query.SelectStmt) []derivedQuery {
	var out []derivedQuery
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.Subquery != nil {
			out = append(out, derivedQuery{q: ref.Subquery, lateral: ref.Lateral})
			return
		}
		var walk func(s query.Statement)
		walk = func(s query.Statement) {
			switch x := s.(type) {
			case *query.SelectStmt:
				out = append(out, derivedQuery{q: x, lateral: ref.Lateral})
			case *query.UnionStmt:
				walk(x.Left)
				walk(x.Right)
			}
		}
		walk(ref.SubqueryStmt)
	}
	add(q.From)
	for _, j := range q.Joins {
		if j != nil {
			add(j.Table)
		}
	}
	return out
}

// resolveOuterRefsInDerived resolves the outer references of a derived
// table's query (resolveOuterRefsInNestedQuery), returning ref itself when
// none changed, so an uncorrelated subquery stays cached
// (subqueryChanged).
func resolveOuterRefsInDerived(ref *query.TableRef, outerRow []interface{}, outerColumns []ColumnDef, innerTables map[string]bool) *query.TableRef {
	if ref == nil {
		return nil
	}
	if jt := ref.JSONTable; jt != nil && jt.Expr != nil {
		// JSON_TABLE's document may read the outer query's row (MySQL's
		// outer references): JSON_TABLE(o.doc, ...) in a subquery failed
		// with "unknown column in the document argument".
		if doc := resolveOuterRefsInExpr(jt.Expr, outerRow, outerColumns, innerTables); doc != jt.Expr {
			copiedJT := *jt
			copiedJT.Expr = doc
			copied := *ref
			copied.JSONTable = &copiedJT
			return &copied
		}
		return ref
	}
	if ref.Subquery != nil {
		resolved := resolveOuterRefsInNestedQuery(ref.Subquery, outerRow, outerColumns, innerTables)
		if !subqueryChanged(ref.Subquery, resolved) {
			return ref
		}
		copied := *ref
		copied.Subquery = resolved
		return &copied
	}
	if ref.SubqueryStmt == nil {
		return ref
	}
	var resolve func(s query.Statement) query.Statement
	resolve = func(s query.Statement) query.Statement {
		switch x := s.(type) {
		case *query.SelectStmt:
			if resolved := resolveOuterRefsInNestedQuery(x, outerRow, outerColumns, innerTables); subqueryChanged(x, resolved) {
				return resolved
			}
		case *query.UnionStmt:
			left, right := resolve(x.Left), resolve(x.Right)
			if left != x.Left || right != x.Right {
				copied := *x
				copied.Left, copied.Right = left, right
				return &copied
			}
		}
		return s
	}
	stmt := resolve(ref.SubqueryStmt)
	if stmt == ref.SubqueryStmt {
		return ref
	}
	copied := *ref
	copied.SubqueryStmt = stmt
	return &copied
}

func resolveOuterRefsInQueryScoped(subquery *query.SelectStmt, outerRow []interface{}, outerColumns []ColumnDef, outerUnqualified map[string]string) *query.SelectStmt {
	return resolveOuterRefsInQueryScopedWith(subquery, outerRow, outerColumns, outerUnqualified, nil)
}

// resolveOuterRefsInQueryScopedWith is resolveOuterRefsInQueryScoped with
// the qualified references' source keys (qualifiedSourceKeys, computed
// only when there is an outer row to resolve against).
func resolveOuterRefsInQueryScopedWith(subquery *query.SelectStmt, outerRow []interface{}, outerColumns []ColumnDef, outerUnqualified map[string]string, sourceKeys func(*query.SelectStmt) map[string]bool) *query.SelectStmt {
	if subquery == nil || outerRow == nil || len(outerColumns) == 0 {
		return subquery
	}

	// Build set of table names that are "inner" (part of the subquery itself)
	// When an alias exists, only register the alias as inner - the original table name
	// may refer to the outer query's table in correlated subqueries.
	innerTables := make(map[string]bool)
	if subquery.From != nil {
		if subquery.From.Alias != "" {
			innerTables[toLowerFast(subquery.From.Alias)] = true
		} else {
			innerTables[toLowerFast(subquery.From.Name)] = true
		}
	}
	for _, join := range subquery.Joins {
		if join.Table != nil {
			if join.Table.Alias != "" {
				innerTables[toLowerFast(join.Table.Alias)] = true
			} else {
				innerTables[toLowerFast(join.Table.Name)] = true
			}
		}
	}
	for name, clause := range outerUnqualified {
		if strings.HasPrefix(name, outerNestedKey) {
			i := strings.IndexByte(name[len(outerNestedKey):], 0) + len(outerNestedKey) + 1
			innerTables[name[:i]+outerLevelKey(name[i:], clause)] = true
			if clause != "" {
				innerTables[name[:i]+outerAmbiguousKey+"*"] = true
			}
			continue
		}
		innerTables[outerLevelKey(name, clause)] = true
		if clause != "" {
			innerTables[outerAmbiguousKey+"*"] = true
		}
	}
	if sourceKeys != nil {
		for k := range sourceKeys(subquery) { // catalog_qualified_outer.go
			innerTables[k] = true
		}
	}
	return resolveOuterRefsInQueryWith(subquery, outerRow, outerColumns, innerTables)
}

// resolveOuterRefsInNestedQuery resolves, inside a subquery nested in the
// subquery being resolved, the qualified references to the outer row: a
// table the nested query (or any query between it and the outer one)
// declares shadows the outer one. Unqualified names resolve to the outer
// row only as outerUnqualifiedNames found them for this nested query
// (outerNestedKey entries: no query between has the name); the rest are
// left to the nested query's own resolution. Without this, an innermost
// subquery that named the outermost table two levels up failed with
// "column not found".
func resolveOuterRefsInNestedQuery(nested *query.SelectStmt, outerRow []interface{}, outerColumns []ColumnDef, innerTables map[string]bool) *query.SelectStmt {
	if nested == nil {
		return nil
	}
	own := outerNestedKey + nestedQueryID(nested) + "\x00"
	scope := make(map[string]bool, len(innerTables)+1+len(nested.Joins))
	for name := range innerTables {
		switch {
		case strings.HasPrefix(name, own):
			scope[name[len(own):]] = true
		case strings.HasPrefix(name, outerUnqualifiedKey), strings.HasPrefix(name, outerAmbiguousKey):
		default:
			scope[name] = true
		}
	}
	addRef := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.Alias != "" {
			scope[toLowerFast(ref.Alias)] = true
		} else {
			scope[toLowerFast(ref.Name)] = true
		}
	}
	addRef(nested.From)
	for _, join := range nested.Joins {
		if join != nil {
			addRef(join.Table)
		}
	}
	return resolveOuterRefsInQueryWith(nested, outerRow, outerColumns, scope)
}

func resolveOuterRefsInQueryWith(subquery *query.SelectStmt, outerRow []interface{}, outerColumns []ColumnDef, innerTables map[string]bool) *query.SelectStmt {
	// Clone the subquery and resolve outer references
	result := *subquery // shallow copy

	// Resolve in SELECT columns
	if len(result.Columns) > 0 {
		newCols := make([]query.Expression, len(result.Columns))
		for i, col := range result.Columns {
			newCols[i] = resolveOuterRefsInExpr(col, outerRow, outerColumns, innerTables)
		}
		result.Columns = newCols
	}

	// Resolve in WHERE clause
	if result.Where != nil {
		result.Where = resolveOuterRefsInExpr(result.Where, outerRow, outerColumns, innerTables)
	}

	// Resolve in HAVING clause
	if result.Having != nil {
		result.Having = resolveOuterRefsInExpr(result.Having, outerRow, outerColumns, innerTables)
	}

	// Resolve in ORDER BY
	if len(result.OrderBy) > 0 {
		newOrderBy := make([]*query.OrderByExpr, len(result.OrderBy))
		for i, ob := range result.OrderBy {
			newOB := *ob
			newOB.Expr = outerValueNotOrdinal(ob.Expr, resolveOuterRefsInExpr(newOB.Expr, outerRow, outerColumns, innerTables))
			newOrderBy[i] = &newOB
		}
		result.OrderBy = newOrderBy
	}

	// Resolve in GROUP BY
	if len(result.GroupBy) > 0 {
		newGroupBy := make([]query.Expression, len(result.GroupBy))
		for i, gb := range result.GroupBy {
			newGroupBy[i] = outerValueNotOrdinal(gb, resolveOuterRefsInExpr(gb, outerRow, outerColumns, innerTables))
		}
		result.GroupBy = newGroupBy
	}

	// Resolve in join conditions and derived tables
	result.From = resolveOuterRefsInDerived(result.From, outerRow, outerColumns, innerTables)
	if len(result.Joins) > 0 {
		newJoins := make([]*query.JoinClause, len(result.Joins))
		for i, join := range result.Joins {
			newJoin := *join
			if newJoin.Condition != nil {
				newJoin.Condition = resolveOuterRefsInExpr(newJoin.Condition, outerRow, outerColumns, innerTables)
			}
			newJoin.Table = resolveOuterRefsInDerived(newJoin.Table, outerRow, outerColumns, innerTables)
			newJoins[i] = &newJoin
		}
		result.Joins = newJoins
	}
	return &result
}

// outerValueExpr is the expression an outer column's value is substituted
// as: a JSON column's value stays JSON (CAST(v AS JSON)), so a condition
// or comparison of it in the subquery follows MySQL's JSON rules (EXISTS
// (SELECT 1 FROM t2 WHERE t1.j) of an object was false).
func outerValueExpr(col *ColumnDef, v interface{}) query.Expression {
	if v != nil && strings.EqualFold(col.Type, "JSON") {
		return &query.CastExpr{Expr: valueToExpr(v), DataType: query.TokenJSON, TypeName: "JSON", Length: -1, Scale: -1}
	}
	return valueToExpr(v)
}

func resolveOuterRefsInExpr(expr query.Expression, outerRow []interface{}, outerColumns []ColumnDef, innerTables map[string]bool) query.Expression {
	if expr == nil {
		return nil
	}

	switch e := expr.(type) {
	case *query.Identifier:
		lower := toLowerFast(e.Name)
		if innerTables[outerUnqualifiedKey+lower] {
			for i, col := range outerColumns {
				if strings.EqualFold(col.Name, e.Name) && i < len(outerRow) {
					return outerValueExpr(&outerColumns[i], outerRow[i])
				}
			}
		}
		if innerTables[outerAmbiguousKey+"*"] {
			for _, clause := range outerResolutionClauses {
				if innerTables[outerLevelKey(lower, clause)] {
					// Evaluated, not substituted: two outer columns have
					// the name (MySQL's 1052, in the protocol's wording).
					err := fmt.Errorf("ambiguous column name: %s in %s", e.Name, clause)
					return &query.PredicateFunc{Fn: func(query.Evaluator) (interface{}, error) { return nil, err }}
				}
			}
		}
		return e
	case *query.QualifiedIdentifier:
		tableName := toLowerFast(e.Table)
		if innerTables[tableName] {
			// An inner source of that name catches the reference unless
			// every one between it and the outer row lacks the column
			// (catalog_qualified_outer.go); then only the outer t.c itself
			// is read, never another outer column of the name.
			if innerSourceLacksColumn(innerTables, tableName, e.Column) {
				if v := outerQualifiedValue(e, outerRow, outerColumns, innerTables); v != nil {
					return v
				}
			}
			return e
		}
		// If this table is NOT in the inner query's tables, it's an outer reference
		{
			// Find the column in outer columns by matching sourceTbl and column name
			for i, col := range outerColumns {
				if strings.EqualFold(col.sourceTbl, e.Table) &&
					strings.EqualFold(col.Name, e.Column) {
					if i < len(outerRow) {
						return outerValueExpr(&outerColumns[i], outerRow[i])
					}
				}
			}
			// Fallback: match just column name (for unqualified outer columns)
			for i, col := range outerColumns {
				if strings.EqualFold(col.Name, e.Column) && i < len(outerRow) {
					return outerValueExpr(&outerColumns[i], outerRow[i])
				}
			}
		}
		return e
	case *query.BinaryExpr:
		left := resolveOuterRefsInExpr(e.Left, outerRow, outerColumns, innerTables)
		right := resolveOuterRefsInExpr(e.Right, outerRow, outerColumns, innerTables)
		if left != e.Left || right != e.Right {
			return &query.BinaryExpr{Left: left, Operator: e.Operator, Right: right}
		}
		return e
	case *query.UnaryExpr:
		inner := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		if inner != e.Expr {
			return &query.UnaryExpr{Operator: e.Operator, Expr: inner}
		}
		return e
	case *query.FunctionCall:
		newArgs := make([]query.Expression, len(e.Args))
		changed := false
		for i, arg := range e.Args {
			newArgs[i] = resolveOuterRefsInExpr(arg, outerRow, outerColumns, innerTables)
			if newArgs[i] != arg {
				changed = true
			}
		}
		newOrderBy := make([]*query.OrderByExpr, len(e.OrderBy))
		for i, ob := range e.OrderBy {
			if ob == nil {
				continue
			}
			copied := *ob
			copied.Expr = resolveOuterRefsInExpr(ob.Expr, outerRow, outerColumns, innerTables)
			if copied.Expr != ob.Expr {
				changed = true
			}
			newOrderBy[i] = &copied
		}
		newFilter := resolveOuterRefsInExpr(e.Filter, outerRow, outerColumns, innerTables)
		if newFilter != e.Filter {
			changed = true
		}
		if changed {
			return &query.FunctionCall{Name: e.Name, Args: newArgs, Distinct: e.Distinct, OrderBy: newOrderBy, Filter: newFilter}
		}
		return e
	case *query.RowExpr:
		return query.MapRow(e, func(x query.Expression) query.Expression {
			return resolveOuterRefsInExpr(x, outerRow, outerColumns, innerTables)
		})
	case *query.InExpr:
		left := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		newList := make([]query.Expression, len(e.List))
		changed := left != e.Expr
		for i, v := range e.List {
			newList[i] = resolveOuterRefsInExpr(v, outerRow, outerColumns, innerTables)
			if newList[i] != v {
				changed = true
			}
		}
		sub := e.Subquery
		if sub != nil {
			// An unchanged subquery keeps its node: a copy made per
			// resolution missed the subquery caches keyed by it, so
			// nested IN subqueries ran 2^depth times.
			if resolved := resolveOuterRefsInNestedQuery(sub, outerRow, outerColumns, innerTables); subqueryChanged(sub, resolved) {
				sub, changed = resolved, true
			}
		}
		if changed {
			return &query.InExpr{Expr: left, List: newList, Not: e.Not, Subquery: sub, Compare: e.Compare, All: e.All}
		}
		return e
	case *query.SubqueryExpr:
		resolved := resolveOuterRefsInNestedQuery(e.Query, outerRow, outerColumns, innerTables)
		if e.Query != nil && !subqueryChanged(e.Query, resolved) {
			return e
		}
		return &query.SubqueryExpr{Query: resolved}
	case *query.ExistsExpr:
		resolved := resolveOuterRefsInNestedQuery(e.Subquery, outerRow, outerColumns, innerTables)
		if e.Subquery != nil && !subqueryChanged(e.Subquery, resolved) {
			return e
		}
		return &query.ExistsExpr{Subquery: resolved, Not: e.Not}
	case *query.BetweenExpr:
		expr := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		lower := resolveOuterRefsInExpr(e.Lower, outerRow, outerColumns, innerTables)
		upper := resolveOuterRefsInExpr(e.Upper, outerRow, outerColumns, innerTables)
		if expr != e.Expr || lower != e.Lower || upper != e.Upper {
			return &query.BetweenExpr{Expr: expr, Lower: lower, Upper: upper, Not: e.Not}
		}
		return e
	case *query.IsNullExpr:
		inner := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		if inner != e.Expr {
			return &query.IsNullExpr{Expr: inner, Not: e.Not}
		}
		return e
	case *query.LikeExpr:
		expr := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		pattern := resolveOuterRefsInExpr(e.Pattern, outerRow, outerColumns, innerTables)
		escape := resolveOuterRefsInExpr(e.Escape, outerRow, outerColumns, innerTables)
		if expr != e.Expr || pattern != e.Pattern || escape != e.Escape {
			return &query.LikeExpr{Expr: expr, Pattern: pattern, Not: e.Not, Escape: escape}
		}
		return e
	case *query.CaseExpr:
		caseExpr := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		newWhens := make([]*query.WhenClause, len(e.Whens))
		for i, w := range e.Whens {
			cond := resolveOuterRefsInExpr(w.Condition, outerRow, outerColumns, innerTables)
			result := resolveOuterRefsInExpr(w.Result, outerRow, outerColumns, innerTables)
			newWhens[i] = &query.WhenClause{Condition: cond, Result: result}
		}
		elseExpr := resolveOuterRefsInExpr(e.Else, outerRow, outerColumns, innerTables)
		return &query.CaseExpr{Expr: caseExpr, Whens: newWhens, Else: elseExpr}
	case *query.OuterRef:
		return resolveOuterRef(e, outerRow, outerColumns) // catalog_using_nested.go
	case *query.AliasExpr:
		inner := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables)
		if inner != e.Expr {
			return &query.AliasExpr{Expr: inner, Alias: e.Alias}
		}
		return e
	case *query.UserVarAssign:
		if v := resolveOuterRefsInExpr(e.Value, outerRow, outerColumns, innerTables); v != e.Value {
			return &query.UserVarAssign{Name: e.Name, Value: v, Store: e.Store}
		}
		return e
	case *query.CastExpr:
		// CAST(o.col AS CHAR) in a correlated subquery reads the outer row.
		if inner := resolveOuterRefsInExpr(e.Expr, outerRow, outerColumns, innerTables); inner != e.Expr {
			cast := *e
			cast.Expr = inner
			return &cast
		}
		return e
	default:
		return e
	}
}

func tokenTypeToColumnType(t query.TokenType) string {
	switch t {
	case query.TokenInteger:
		return "INTEGER"
	case query.TokenText:
		return "TEXT"
	case query.TokenReal:
		return "REAL"
	case query.TokenBlob:
		return "BLOB"
	case query.TokenBoolean:
		return "BOOLEAN"
	case query.TokenJSON:
		return "JSON"
	case query.TokenDate:
		return "DATE"
	case query.TokenTimestamp:
		return "TIMESTAMP"
	case query.TokenVector:
		return "VECTOR"
	default:
		return "TEXT"
	}
}

func (t *TableDef) buildColumnIndexCache() {
	t.columnIndices = make(map[string]int, len(t.Columns))
	for i, col := range t.Columns {
		t.columnIndices[toLowerFast(col.Name)] = i
	}
}

// columnIndexCacheMu guards the LAZY build of TableDef.columnIndices.
//
// Package-level, not a TableDef field: TableDef is copied by value
// (cloneTableDef), so a mutex field would be copied along with the value and
// trip go vet's copylocks check. Contention is cold-only - DDL, clone, txn
// replay and schema load all build the cache eagerly.
var columnIndexCacheMu sync.Mutex

func (t *TableDef) GetColumnIndex(name string) int {
	// Every access to the field goes through the mutex. Checking without the
	// lock and locking only when nil is still a race: the map header is
	// multi-word, so the unsynchronized read can tear, not merely go stale.
	// The map is never written after the build, so the lookups below need no
	// further synchronization.
	columnIndexCacheMu.Lock()
	if t.columnIndices == nil {
		t.buildColumnIndexCache()
	}
	indices := t.columnIndices
	columnIndexCacheMu.Unlock()

	// Fast path: exact case match (common when parsed SQL matches DDL).
	if idx, ok := indices[name]; ok {
		return idx
	}
	// Fallback: case-insensitive lookup.
	if idx, ok := indices[toLowerFast(name)]; ok {
		return idx
	}
	return -1
}

func (t *TableDef) isPrimaryKeyColumn(name string) bool {
	for _, pkCol := range t.PrimaryKey {
		if strings.EqualFold(pkCol, name) {
			return true
		}
	}
	return false
}

// errNoPartition is MySQL's 1526 for a value no partition takes.
func errNoPartition(v interface{}) error {
	text := "NULL"
	if v != nil {
		text = ValueToStringKey(v)
	}
	return fmt.Errorf("Table has no partition for value %s", text) //nolint:staticcheck // MySQL's message (1526)
}

// partitionValueKey is the key a LIST partition matches a value by.
func partitionValueKey(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	if f, ok := toFloat64(v); ok {
		if f == math.Trunc(f) && math.Abs(f) < 1<<62 {
			return "I:" + strconv.FormatInt(int64(f), 10)
		}
		return "F:" + strconv.FormatFloat(f, 'g', -1, 64)
	}
	return "S:" + ValueToStringKey(v)
}

// partitionForValue routes a partition value as MySQL does: RANGE puts
// NULL in the first partition and v in the first whose bound is above it;
// LIST matches the partitions' values (NULL only where listed); HASH is
// MOD(v, n) (NULL is 0); KEY hashes the value. A value no partition takes
// is MySQL's 1526.
func (t *TableDef) partitionForValue(v interface{}) (string, error) {
	name, err := t.routePartitionValue(v)
	if err != nil && t.Partition.ColumnsForm {
		// RANGE/LIST COLUMNS name no value (MySQL's 1526 text).
		return "", fmt.Errorf("Table has no partition for value from column_list") //nolint:staticcheck // MySQL's message (1526)
	}
	return name, err
}

func (t *TableDef) routePartitionValue(v interface{}) (string, error) {
	parts := t.Partition.Partitions
	if len(parts) == 0 {
		return "", errNoPartition(v)
	}
	name := func(i int) string { return t.Name + ":" + parts[i].Name }
	// COLUMNS partitioning compares text under the columns' collations, as
	// MySQL does ('M' is not below 'm' under a _ci collation).
	folds := t.partitionFolds()
	if tuple, ok := v.([]interface{}); ok {
		// Several COLUMNS / KEY columns: the tuple of their values.
		switch t.Partition.Type {
		case query.PartitionTypeRange:
			tuple = foldPartitionTuple(folds, tuple)
			for i := range parts {
				if parts[i].IsMax || tupleBelowBound(tuple, foldPartitionTuple(folds, parts[i].Bounds)) {
					return name(i), nil
				}
			}
		case query.PartitionTypeList:
			key := partitionTupleKey(tuple)
			for i := range parts {
				for _, k := range parts[i].ListKeys {
					if k == key || (folds != nil && foldedTupleKeysEqual(folds, k, key)) {
						return name(i), nil
					}
				}
			}
		case query.PartitionTypeKey:
			h := int64(crc32.ChecksumIEEE([]byte(partitionTupleKey(tuple))))
			if t.Partition.KeyHash > 0 {
				if mh, ok := t.mysqlKeyHash(tuple); ok {
					h = int64(mh)
				}
			}
			if t.Partition.Linear {
				return name(linearHashIndex(h, len(parts))), nil
			}
			return name(int(h % int64(len(parts)))), nil
		}
		return "", errNoPartition(nil)
	}
	switch t.Partition.Type {
	case query.PartitionTypeRange:
		if v == nil {
			return name(0), nil
		}
		f, numeric := toFloat64(v)
		for i := range parts {
			p := &parts[i]
			switch {
			case p.IsMax:
				return name(i), nil
			case p.Bound != "":
				if folds != nil {
					if compareValues(foldPartitionText(folds[0], v), foldPartitionText(folds[0], p.Bound)) < 0 {
						return name(i), nil
					}
				} else if compareValues(v, p.Bound) < 0 {
					return name(i), nil
				}
			case numeric:
				if p.MaxValue == math.MaxInt64 || f < float64(p.MaxValue) {
					return name(i), nil
				}
			}
		}
		return "", errNoPartition(v)
	case query.PartitionTypeList:
		key := partitionValueKey(v)
		listed := false
		for i := range parts {
			if len(parts[i].ListKeys) > 0 {
				listed = true
			}
			for _, k := range parts[i].ListKeys {
				if k == key || (folds != nil && foldedListKeyEqual(folds[0], k, key)) {
					return name(i), nil
				}
			}
		}
		if listed {
			return "", errNoPartition(v)
		}
		// A LIST table created before its values were kept: by number.
		fallthrough
	case query.PartitionTypeHash:
		// NULL is LLONG_MIN, as MySQL's part_val_int gives it: p0 for a
		// power-of-two count, else |LLONG_MIN % n|.
		n := int64(math.MinInt64)
		if i, ok := v.(int64); ok {
			n = i
		} else if v != nil {
			f, ok := toFloat64(v)
			if !ok {
				f, _ = toFloat64(quietArithmeticOperand(v))
			}
			n = int64(f)
		}
		if t.Partition.Linear {
			return name(linearHashIndex(n, len(parts))), nil
		}
		idx := n % int64(len(parts))
		if idx < 0 {
			idx = -idx
		}
		return name(int(idx)), nil
	case query.PartitionTypeKey:
		if t.Partition.KeyHash > 0 {
			if mh, ok := t.mysqlKeyHash([]interface{}{v}); ok {
				if t.Partition.Linear {
					return name(linearHashIndex(int64(mh), len(parts))), nil
				}
				return name(int(mh % uint32(len(parts)))), nil
			}
		}
		if v == nil {
			return name(0), nil
		}
		h := crc32.ChecksumIEEE([]byte(ValueToStringKey(v)))
		if t.Partition.Linear {
			return name(linearHashIndex(int64(h), len(parts))), nil
		}
		return name(int(h % uint32(len(parts)))), nil
	}
	return "", errNoPartition(v)
}

// partitionValue is the value a row is partitioned by: the partitioning
// expression evaluated over the row, the partitioning column's value, or
// for KEY () the first primary key column's.
func (c *Catalog) partitionValue(t *TableDef, row []interface{}) (interface{}, error) {
	info := t.Partition
	if info.Expr != "" {
		cached, ok := partitionExprs.Load(info.Expr)
		if !ok {
			e, err := query.ParseExpression(info.Expr)
			if err != nil {
				return nil, fmt.Errorf("partition expression %q: %w", info.Expr, err)
			}
			cached, _ = partitionExprs.LoadOrStore(info.Expr, e)
		}
		return evaluateExpression(c, row, t.Columns, cached.(query.Expression), nil)
	}
	if cols := t.partitionTupleColumns(); cols != nil {
		tuple := make([]interface{}, len(cols))
		for i, name := range cols {
			idx := t.GetColumnIndex(name)
			if idx < 0 || idx >= len(row) {
				return nil, fmt.Errorf("partition column '%s' not found in table '%s'", name, t.Name)
			}
			tuple[i] = row[idx]
		}
		return tuple, nil
	}
	col := info.Column
	if col == "" && len(t.PrimaryKey) > 0 {
		col = t.PrimaryKey[0]
	}
	idx := t.GetColumnIndex(col)
	if idx < 0 || idx >= len(row) {
		return nil, fmt.Errorf("partition column '%s' not found in table '%s'", col, t.Name)
	}
	return row[idx], nil
}

// getPartitionTreeNames returns all partition tree names for a partitioned table
// Used for SELECT to scan all partitions
func (t *TableDef) getPartitionTreeNames() []string {
	if t.Partition == nil {
		return []string{t.Name}
	}

	names := make([]string, len(t.Partition.Partitions))
	for i, p := range t.Partition.Partitions {
		names[i] = t.Name + ":" + p.Name
	}
	return names
}

// recordForUpdateReads implements SELECT ... FOR UPDATE optimistic locking for a
// simple single-table query inside an explicit transaction: it records each
// matching row into the transaction's read set (recordManagerRead), so a
// concurrent transaction that modifies one of those rows makes THIS transaction's
// commit-time read-validation fail (ErrConflict) — giving the classic
// read-modify-write pattern (SELECT ... FOR UPDATE; UPDATE) lost-update
// prevention that a bare SELECT-then-UPDATE lacks under Read Committed.
//
// It is a no-op outside an explicit transaction, for FOR SHARE, and for
// non-simple queries (joins, aggregates, GROUP BY, subqueries) — those fall back
// to the default Read Committed behavior. Must be called with c.mu held.
func (c *Catalog) recordForUpdateReads(table *TableDef, stmt *query.SelectStmt, args []interface{}, queryTime time.Time) error {
	if c.getCurrentTxn() == nil {
		return nil
	}
	tree, ok := c.tableTrees[table.Name]
	if !ok {
		return nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	// REPEATABLE READ and SERIALIZABLE: the rows and gaps the read covers
	// (catalog_gap_locks.go).
	if ts := c.getCurrentTxn(); gapLocking(ts) {
		names := []string{table.Name}
		if alias != "" {
			names = []string{alias}
		}
		if err := c.lockReadGaps(ts, table, stmt.Where, args, names, true, ts.shareLocking); err != nil {
			return err
		}
	}
	// Read only the rows an index or the primary key finds for the WHERE
	// (a superset of the matching rows; the WHERE is evaluated on each).
	// Every FOR UPDATE used to read and sort the whole table, which made
	// `SELECT ... WHERE id = ? FOR UPDATE` cost 150 times a plain SELECT on
	// 20,000 rows.
	if stmt.Where != nil {
		keys, useIndex, err := c.useIndexForQueryWithArgs(table.Name, stmt.Where, args, alias)
		if err != nil {
			return err
		}
		if useIndex {
			for _, k := range keys {
				valueData, gerr := tree.Get([]byte(k))
				if gerr != nil || valueData == nil {
					continue // not committed: no row to lock (or the transaction's own)
				}
				if err := c.lockForUpdateRow(table, stmt, args, queryTime, tree, []byte(k), valueData); err != nil {
					return err
				}
			}
			return nil
		}
	}
	c.forUpdateFullScans.Add(1)
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.HasNext() {
		key, valueData, err := iter.Next()
		if err != nil {
			return err
		}
		if err := c.lockForUpdateRow(table, stmt, args, queryTime, tree, key, valueData); err != nil {
			return err
		}
	}
	return nil
}

// lockForUpdateRow locks and records one row read by SELECT ... FOR UPDATE
// when it is live and matches the WHERE.
func (c *Catalog) lockForUpdateRow(table *TableDef, stmt *query.SelectStmt, args []interface{}, queryTime time.Time, tree btree.TreeStore, key, valueData []byte) error {
	vrow, err := decodeVersionedRow(valueData, len(table.Columns))
	if err != nil {
		return err
	}
	if vrow.Version.DeletedAt != 0 {
		return nil
	}
	if stmt.Where != nil {
		match, werr := evaluateWhere(c, vrow.Data, table.Columns, stmt.Where, args)
		if werr != nil {
			return werr
		}
		if !match {
			return nil
		}
	}
	// A commit can cross a second boundary after SELECT captures queryTime.
	// Recording that newer value would validate at commit even though the
	// result scan hides it, allowing a caller to overwrite an unseen row.
	if vrow.Version.CreatedAt > queryTime.Unix() {
		return txn.ErrConflict
	}
	// Lock the row (catalog_row_locks.go) when the engine marked the
	// statement: another transaction's write to it then waits for this
	// one, as in InnoDB, instead of failing this transaction at COMMIT.
	// A row locked by another transaction returns a *RowLockWait; the
	// engine re-runs the SELECT once it is free. Writers are held off
	// (forUpdateMu) for the whole SELECT, so the row read above is
	// still current.
	ts := c.getCurrentTxn()
	if _, err := c.lockRowMode(ts, table.Name, string(key), ts != nil && ts.shareLocking); err != nil {
		return err
	}
	c.recordManagerRead(table.Name, string(key), valueData, tree)
	return nil
}

// getTableTreesForScan returns all B-trees for scanning a table
// For partitioned tables, returns all partition trees; for non-partitioned, returns the single tree
func (c *Catalog) getTableTreesForScan(table *TableDef) ([]btree.TreeStore, error) {
	return c.getTableTreesForScanWithOptions(table, fdw.ScanOptions{})
}

// fdwMaterializeTime is the fixed CreatedAt stamped on foreign-table rows
// materialized at scan time. It is deliberately in the distant past (1970) so
// such rows are always visible to the current query regardless of the query's
// snapshot time — foreign tables carry no temporal history.
var fdwMaterializeTime = time.Unix(1, 0)

func (c *Catalog) getTableTreesForScanWithOptions(table *TableDef, scanOptions fdw.ScanOptions) ([]btree.TreeStore, error) {
	// Foreign table: materialize FDW data into a temporary B-tree
	if table.Type == "foreign" {
		ft, ok := c.foreignTables[table.Name]
		if !ok {
			return nil, ErrTableNotFound
		}
		if c.fdwRegistry == nil {
			return nil, fmt.Errorf("fdw registry not initialized")
		}
		wrapper, ok := c.fdwRegistry.Get(ft.Wrapper)
		if !ok {
			return nil, fmt.Errorf("foreign data wrapper '%s' not found", ft.Wrapper)
		}
		if err := wrapper.Open(ft.Options); err != nil {
			return nil, fmt.Errorf("fdw open failed: %w", err)
		}
		defer wrapper.Close()
		cols := make([]string, len(ft.Columns))
		for i, col := range ft.Columns {
			cols[i] = col.Name
		}
		if len(scanOptions.Columns) == 0 {
			scanOptions.Columns = cols
		}
		maxMaterializedBytes, err := parseFDWMaterializedByteLimit(ft.Options)
		if err != nil {
			return nil, err
		}
		var materializedBytes int64

		// One scan's rows: kept in memory, never in the file.
		tmpTree := btree.NewTransientBTree(c.pool)

		// Stop materializing a canceled query: the engine turns the cancellation
		// into an error, but the wrapper would otherwise keep reading rows.
		fdwCancel := c.newCancelCheck()
		putRow := func(rowIndex int, row []interface{}) error {
			if fdwCancel.canceled() {
				return fdwCancel.err()
			}
			row = expandFDWProjectedRow(row, cols, scanOptions.Columns)
			if maxMaterializedBytes > 0 {
				materializedBytes += estimateFDWRowBytes(row)
				if materializedBytes > maxMaterializedBytes {
					return fmt.Errorf("fdw materialized byte limit exceeded: max_materialized_bytes=%d", maxMaterializedBytes)
				}
			}
			key := []byte("fdw:" + strconv.Itoa(rowIndex))
			// Stamp the materialized row with a fixed early CreatedAt (not
			// time.Now) so it is ALWAYS visible to the current query. Foreign
			// tables are re-materialized fresh per scan and carry no temporal
			// history; using the wall clock made a row's CreatedAt occasionally
			// exceed the query's queryTime (captured microseconds earlier) when
			// the scan straddled a Unix-second boundary, so the temporal
			// visibility check treated the fresh rows as "created in the future"
			// and dropped them — an intermittent empty result (~1 in 2000).
			val, err := encodeVersionedRow(row, &fdwMaterializeTime)
			if err != nil {
				return err
			}
			if err := tmpTree.Put(key, val); err != nil {
				return err
			}
			return nil
		}

		if streaming, ok := wrapper.(fdw.StreamingForeignDataWrapper); ok {
			cursor, err := streaming.OpenScan(ft.TableName, scanOptions)
			if err != nil {
				return nil, fmt.Errorf("fdw scan failed: %w", err)
			}
			rowIndex := 0
			for {
				row, err := cursor.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					_ = cursor.Close()
					return nil, fmt.Errorf("fdw scan failed: %w", err)
				}
				if err := putRow(rowIndex, row); err != nil {
					_ = cursor.Close()
					return nil, err
				}
				rowIndex++
			}
			if err := cursor.Close(); err != nil {
				return nil, fmt.Errorf("fdw cursor close failed: %w", err)
			}
			return []btree.TreeStore{tmpTree}, nil
		}

		rows, err := wrapper.Scan(ft.TableName, cols)
		if err != nil {
			return nil, fmt.Errorf("fdw scan failed: %w", err)
		}
		for i, row := range rows {
			if err := putRow(i, row); err != nil {
				return nil, err
			}
		}
		return []btree.TreeStore{tmpTree}, nil
	}

	if table.Partition == nil {
		tree, exists := c.tableTrees[table.Name]
		if !exists {
			return nil, ErrTableNotFound
		}
		return []btree.TreeStore{c.tableTreeForRead(table.Name, tree)}, nil
	}

	// Partitioned table - collect all partition trees
	treeNames := table.getPartitionTreeNames()
	trees := make([]btree.TreeStore, 0, len(treeNames))
	for _, name := range treeNames {
		if tree, exists := c.tableTrees[name]; exists {
			trees = append(trees, c.tableTreeForRead(name, tree))
		}
	}
	return trees, nil
}

func expandFDWProjectedRow(row []interface{}, allColumns []string, scanColumns []string) []interface{} {
	if len(scanColumns) == 0 || fdwScanColumnsMatchAllColumns(scanColumns, allColumns) {
		return row
	}
	expanded := make([]interface{}, len(allColumns))
	for i, col := range scanColumns {
		if i >= len(row) {
			break
		}
		for dst, allCol := range allColumns {
			if strings.EqualFold(allCol, col) {
				expanded[dst] = row[i]
				break
			}
		}
	}
	return expanded
}

func fdwScanColumnsMatchAllColumns(scanColumns []string, allColumns []string) bool {
	if len(scanColumns) != len(allColumns) {
		return false
	}
	for i := range allColumns {
		if !strings.EqualFold(scanColumns[i], allColumns[i]) {
			return false
		}
	}
	return true
}

var sqlStringEscaper = strings.NewReplacer(`\`, `\\`, "'", "''")

// ExpressionSQL is expr written as SQL text (EXPLAIN FORMAT=TREE's
// conditions).
func ExpressionSQL(expr query.Expression) string { return exprToSQL(expr) }

func exprToSQL(expr query.Expression) string {
	if expr == nil {
		return ""
	}
	switch e := expr.(type) {
	case *query.DefaultExpr:
		return "DEFAULT"
	case *query.PlaceholderExpr:
		return "?"
	case *query.VectorLiteral:
		values := make([]string, len(e.Values))
		for i, v := range e.Values {
			values[i] = strconv.FormatFloat(v, 'g', -1, 64)
		}
		return "[" + strings.Join(values, ", ") + "]"
	case *query.SubqueryExpr:
		return "(" + selectStmtToSQL(e.Query) + ")"
	case *query.ExistsExpr:
		prefix := "EXISTS "
		if e.Not {
			prefix = "NOT EXISTS "
		}
		return "(" + prefix + "(" + selectStmtToSQL(e.Subquery) + "))"
	case *query.MatchExpr:
		mode := ""
		if e.Mode != "" {
			mode = " IN " + e.Mode
		}
		return "MATCH(" + exprListSQL(e.Columns) + ") AGAINST (" + exprToSQL(e.Pattern) + mode + ")"
	case *query.WindowExpr:
		return windowSQL(e)
	case *query.NumberLiteral:
		return numberLiteralSQL(e)
	case *query.StringLiteral:
		if e.Hex {
			// Preserve the distinction between bit and hex literals.
			return query.ExprToString(e)
		}
		if strings.EqualFold(e.Introducer, "_binary") {
			// A binary string's bytes need not be UTF-8: written in hex,
			// it stays a binary string (no hex literal) when read back.
			return fmt.Sprintf("_binary X'%X'", e.Value)
		}
		// Backslashes are escaped: the text is parsed again (stored
		// DEFAULT, CHECK and generated expressions), and a DEFAULT
		// 'OCA\\Work' (Nextcloud) read back as 'OCAWork' after a restart.
		prefix := ""
		if e.Introducer != "" {
			prefix = e.Introducer + " "
		}
		return prefix + "'" + sqlStringEscaper.Replace(e.Value) + "'"
	case *query.BooleanLiteral:
		if e.Value {
			return "TRUE"
		}
		return "FALSE"
	case *query.NullLiteral:
		return "NULL"
	case *query.Identifier:
		// A column named like a keyword (`order`) or starting with a digit
		// is quoted, or the stored text (a CHECK, DEFAULT, generated
		// column) does not parse back: a table with an UNSIGNED `order`
		// column made its database fail to open.
		if strings.HasPrefix(e.Name, "@") || strings.Contains(e.Name, ".") {
			return e.Name
		}
		return query.QuoteIdentifier(e.Name)
	case *query.QualifiedIdentifier:
		return query.QuoteIdentifier(e.Table) + "." + query.QuoteIdentifier(e.Column)
	case *query.ColumnRef:
		if e.Table != "" {
			return query.QuoteIdentifier(e.Table) + "." + query.QuoteIdentifier(e.Column)
		}
		return query.QuoteIdentifier(e.Column)
	case *query.StarExpr:
		if e.Table != "" {
			return query.QuoteIdentifier(e.Table) + ".*"
		}
		return "*"
	case *query.AliasExpr:
		return exprToSQL(e.Expr) + " AS " + query.QuoteIdentifier(e.Alias)
	case *query.UserVariable:
		return "@" + e.Name
	case *query.UserVarAssign:
		return "@" + e.Name + " := " + exprToSQL(e.Value)
	case *query.BinaryExpr:
		left := exprToSQL(e.Left)
		right := exprToSQL(e.Right)
		op := ""
		switch e.Operator {
		case query.TokenEq:
			op = "="
		case query.TokenNeq:
			op = "!="
		case query.TokenLt:
			op = "<"
		case query.TokenGt:
			op = ">"
		case query.TokenLte:
			op = "<="
		case query.TokenGte:
			op = ">="
		case query.TokenAnd:
			op = "AND"
		case query.TokenOr:
			op = "OR"
		case query.TokenPlus:
			op = "+"
		case query.TokenMinus:
			op = "-"
		case query.TokenStar:
			op = "*"
		case query.TokenSlash:
			op = "/"
		case query.TokenPercent:
			op = "%"
		case query.TokenConcat:
			op = "||"
		case query.TokenLike:
			op = "LIKE"
		case query.TokenIn:
			op = "IN"
		case query.TokenIs:
			op = "IS"
		case query.TokenBitAnd:
			op = "&"
		case query.TokenBitOr:
			op = "|"
		case query.TokenBitXor:
			op = "^"
		case query.TokenShiftLeft:
			op = "<<"
		case query.TokenShiftRight:
			op = ">>"
		case query.TokenNullSafeEq:
			op = "<=>"
		default:
			op = "?"
		}
		return fmt.Sprintf("(%s %s %s)", left, op, right)
	case *query.UnaryExpr:
		// Parenthesized: the text is parsed again, and `NOT x` inside
		// `(NOT x) * 1` read NOT (x * 1); `-` of a negative number wrote
		// `--3`, a comment.
		val := exprToSQL(e.Expr)
		if e.Operator == query.TokenNot {
			return "(NOT " + val + ")"
		}
		if e.Operator == query.TokenMinus {
			return "-(" + val + ")"
		}
		if e.Operator == query.TokenBitNot {
			return "~(" + val + ")"
		}
		return val
	case *query.FunctionCall:
		if collation, ok := explicitCollation(e); ok {
			if collation == "binary" {
				return "BINARY " + exprToSQL(e.Args[0])
			}
			return exprToSQL(e.Args[0]) + " COLLATE " + collation
		}
		if e.Extract && len(e.Args) == 1 {
			return "EXTRACT(" + strings.ToUpper(e.Name) + " FROM " + exprToSQL(e.Args[0]) + ")"
		}
		return functionSQL(e)
	case *query.BetweenExpr:
		op := "BETWEEN"
		if e.Not {
			op = "NOT BETWEEN"
		}
		return fmt.Sprintf("(%s %s %s AND %s)", exprToSQL(e.Expr), op, exprToSQL(e.Lower), exprToSQL(e.Upper))
	case *query.RowExpr:
		items := make([]string, len(e.Items))
		for i, item := range e.Items {
			items[i] = exprToSQL(item)
		}
		return "(" + strings.Join(items, ", ") + ")"
	case *query.InExpr:
		op := "IN"
		if e.Not {
			op = "NOT IN"
		}
		if e.Subquery != nil {
			if e.Compare != 0 {
				quantifier := "ANY"
				if e.All {
					quantifier = "ALL"
				}
				op = query.TokenTypeString(e.Compare) + " " + quantifier
			}
			return fmt.Sprintf("(%s %s (%s))", exprToSQL(e.Expr), op, selectStmtToSQL(e.Subquery))
		}
		items := make([]string, len(e.List))
		for i, item := range e.List {
			items[i] = exprToSQL(item)
		}
		return fmt.Sprintf("(%s %s (%s))", exprToSQL(e.Expr), op, strings.Join(items, ", "))
	case *query.CastExpr:
		// The type as written: CAST(x AS UNSIGNED) was persisted as
		// CAST(x AS TEXT) (the storage class), which changes what a stored
		// CHECK, DEFAULT or generated column computes.
		if e.TypeName != "" {
			typ := e.TypeName
			switch {
			case e.Length >= 0 && e.Scale >= 0:
				typ += fmt.Sprintf("(%d, %d)", e.Length, e.Scale)
			case e.Length >= 0:
				typ += fmt.Sprintf("(%d)", e.Length)
			}
			if e.Using {
				return fmt.Sprintf("CONVERT(%s USING %s)", exprToSQL(e.Expr), e.Charset)
			}
			if e.Charset != "" {
				typ += " CHARACTER SET " + e.Charset
			}
			if e.Array {
				typ += " ARRAY"
			}
			return fmt.Sprintf("CAST(%s AS %s)", exprToSQL(e.Expr), typ)
		}
		return fmt.Sprintf("CAST(%s AS %s)", exprToSQL(e.Expr), tokenTypeToColumnType(e.DataType))
	case *query.JSONPathExpr:
		op := "->"
		if e.AsText {
			op = "->>"
		}
		return exprToSQL(e.Column) + op + "'" + sqlStringEscaper.Replace(e.Path) + "'"
	case *query.IsNullExpr:
		// Without this case an IS NULL / IS NOT NULL in a persisted CHECK or
		// DEFAULT fell through to the %v default and was written as a Go
		// struct dump (&{0x... false}), which then failed to re-parse on load
		// and made the whole database unopenable.
		if e.Not {
			return "(" + exprToSQL(e.Expr) + " IS NOT NULL)"
		}
		return "(" + exprToSQL(e.Expr) + " IS NULL)"
	case *query.LikeExpr:
		// Same class as IsNullExpr: LIKE in a CHECK constraint is extremely
		// common and rendered as a struct dump without this case.
		op := " LIKE "
		if e.Not {
			op = " NOT LIKE "
		}
		out := "(" + exprToSQL(e.Expr) + op + exprToSQL(e.Pattern)
		// ESCAPE belongs inside the parentheses: "(a LIKE b) ESCAPE 'c'"
		// does not parse back, so a generated column using it was refused
		// and a stored CHECK could not be loaded (parseStoredExpression
		// repairs that older form). Bind ok, not the value: a nil Escape
		// must not render "ESCAPE ''".
		if e.Escape != nil {
			out += " ESCAPE " + exprToSQL(e.Escape)
		}
		return out + ")"
	case *query.IntervalExpr:
		// d + INTERVAL 1 DAY in a stored DEFAULT, CHECK or generated
		// column: the %v fallback did not parse back.
		return "INTERVAL " + exprToSQL(e.Value) + " " + strings.ToUpper(e.Unit)
	case *query.CaseExpr:
		var sb strings.Builder
		sb.WriteString("CASE")
		if e.Expr != nil {
			sb.WriteString(" " + exprToSQL(e.Expr))
		}
		for _, w := range e.Whens {
			sb.WriteString(" WHEN " + exprToSQL(simpleCaseValue(e, w.Condition)) + " THEN " + exprToSQL(w.Result))
		}
		if e.Else != nil {
			sb.WriteString(" ELSE " + exprToSQL(e.Else))
		}
		sb.WriteString(" END")
		return sb.String()
	default:
		return fmt.Sprintf("%v", expr)
	}
}

func typeTaggedKey(v interface{}) string {
	if v == nil {
		return "\x01NULL\x01"
	}
	switch val := v.(type) {
	case bool:
		// TRUE is 1 (MySQL), so a TRUE literal finds the 1 a BOOLEAN
		// (TINYINT(1)) column stores. Indexes built when such columns held
		// Go bools ("B:1") need REINDEX.
		if val {
			return "I:1"
		}
		return "I:0"
	case []byte:
		// Convert []byte to string for consistent key generation
		return "S:" + escapeNULs(string(val))
	case string:
		return "S:" + escapeNULs(val)
	case float64:
		if val == float64(int64(val)) && val >= -1e15 && val <= 1e15 {
			return "I:" + strconv.FormatInt(int64(val), 10)
		}
		return "F:" + strconv.FormatFloat(val, 'g', -1, 64)
	case float32:
		f := float64(val)
		if f == float64(int64(f)) && f >= -1e15 && f <= 1e15 {
			return "I:" + strconv.FormatInt(int64(f), 10)
		}
		return "F:" + strconv.FormatFloat(f, 'g', -1, 64)
	case query.Decimal:
		// Canonical text, so equal Decimals share a key; a Decimal never
		// equals a float64 (catalog_decimal_exact.go).
		return "D:" + string(val)
	default:
		// All integer kinds (int, int8..int64, uint8..uint64) must produce the
		// same "I:" key as the stored value, which is always int64 (from
		// decodeRow). Previously only int64 had a case, so a Go int/int32 query
		// arg produced "S:100" and the secondary-index exact-match lookup found
		// 0 rows — a silent wrong result for the idiomatic `db.Query(..., 5)`.
		if iv, ok := compareAsInt64(v); ok {
			return "I:" + strconv.FormatInt(iv, 10)
		}
		return "S:" + escapeNULs(ValueToStringKey(v))
	}
}

// escapeNULs makes a typeTaggedKey part safe for the NUL-separated joins in
// buildCompositeIndexKey and the GROUP BY group key without changing
// NUL-free keys: every \x00 becomes \x00\x01. In the escaped output every
// \x00 is followed by the inserted \x01, while a join separator's \x00 is
// followed by the next part's tag byte, so parts remain recoverable and two
// distinct value tuples can no longer produce the same key. Injective and a
// no-op for keys without NUL, so previously persisted keys are unaffected.
func escapeNULs(s string) string {
	if !strings.Contains(s, "\x00") {
		return s
	}
	return strings.ReplaceAll(s, "\x00", "\x00\x01")
}

func buildCompositeIndexKey(table *TableDef, idxDef *IndexDef, row []interface{}) (string, bool) {
	if len(idxDef.Columns) == 0 {
		return "", false
	}
	if len(idxDef.Columns) == 1 {
		colIdx := table.GetColumnIndex(idxDef.Columns[0])
		if colIdx < 0 || colIdx >= len(row) || row[colIdx] == nil {
			return "", false
		}
		return indexColumnKey(idxDef, &table.Columns[colIdx], row[colIdx]), true
	}
	// Composite key: concatenate all column values
	nulls := indexHoldsNulls(idxDef)
	var parts []string
	for _, col := range idxDef.Columns {
		colIdx := table.GetColumnIndex(col)
		if colIdx < 0 || colIdx >= len(row) {
			return "", false
		}
		if row[colIdx] == nil {
			if !nulls {
				return "", false
			}
			parts = append(parts, typeTaggedKey(nil))
			continue
		}
		parts = append(parts, indexColumnKey(idxDef, &table.Columns[colIdx], row[colIdx]))
	}
	return strings.Join(parts, "\x00"), true
}

// indexHoldsNulls reports an index whose entries include rows with NULL
// indexed values (IndexDef.NullEntries; non-unique composite indexes).
func indexHoldsNulls(idxDef *IndexDef) bool {
	return idxDef.NullEntries && !idxDef.Unique && len(idxDef.Columns) > 1
}

// displayIndexKey renders an index key built by buildCompositeIndexKey for
// an error message: the type tags are dropped and composite parts are
// separated by ", ". The raw key put NUL separators and tags such as
// 'S:b\x00I:1' into the UNIQUE violation sent to clients.
func displayIndexKey(key string) string {
	parts := strings.Split(key, "\x00")
	for i, p := range parts {
		if len(p) >= 2 && p[1] == ':' {
			parts[i] = p[2:]
		}
	}
	return strings.Join(parts, ", ")
}

func decodeRow(data []byte, numCols int) ([]interface{}, error) {
	// Use decodeVersionedRow which handles both VersionedRow format and plain row format
	vrow, err := decodeVersionedRow(data, numCols)
	if err != nil {
		return nil, err
	}
	return vrow.Data, nil
}

// EvalExpression evaluates a query expression against the given argument list.
func EvalExpression(expr query.Expression, args []interface{}) (interface{}, error) {
	switch e := expr.(type) {
	case *query.StringLiteral:
		return e.Value, nil
	case *query.NumberLiteral:
		return e.Evaluate(nil)
	case *query.BooleanLiteral:
		return e.Value, nil
	case *query.NullLiteral:
		return nil, nil
	case *query.PlaceholderExpr:
		if e.Index < len(args) {
			return args[e.Index], nil
		}
		return nil, fmt.Errorf("placeholder index out of range")
	case *query.Identifier:
		return e.Name, nil // Return as string for now
	case *query.UnaryExpr:
		val, err := EvalExpression(e.Expr, args)
		if err != nil {
			return nil, err
		}
		if h, ok := query.IsHexLiteral(e.Expr); ok && e.Operator == query.TokenMinus {
			val = h.HexNumber()
		}
		if e.Operator == query.TokenMinus {
			// A whole float64 (numeric literals parse as float64) negates
			// to an int64.
			if f, isFloat := val.(float64); isFloat && isIntegerType(f) {
				return -int64(f), nil
			}
			if n, ok := negateNumber(val); ok {
				return n, nil
			}
		}
		if e.Operator == query.TokenNot {
			if val == nil {
				return nil, nil // NOT NULL = NULL per SQL three-valued logic
			}
			if b, ok := val.(bool); ok {
				return !b, nil
			}
		}
		return val, nil
	case *query.BinaryExpr:
		if _, ok := e.Right.(*query.IntervalExpr); ok {
			// Date arithmetic (DEFAULT (NOW() + INTERVAL 2 HOUR)) needs the
			// full evaluator.
			return e.Evaluate(&EvalContext{Args: args})
		}
		if _, ok := e.Left.(*query.IntervalExpr); ok {
			return e.Evaluate(&EvalContext{Args: args})
		}
		left, err := EvalExpression(e.Left, args)
		if err != nil {
			return nil, err
		}
		right, err := EvalExpression(e.Right, args)
		if err != nil {
			return nil, err
		}
		left, right = query.NumericHexOperands(e.Operator, e.Left, e.Right, left, right)
		return evalBinaryExprValue(left, right, e.Operator)
	case *query.CaseExpr:
		if e.Expr != nil {
			// Simple CASE: CASE expr WHEN val THEN result
			baseVal, err := EvalExpression(e.Expr, args)
			if err != nil {
				return nil, err
			}
			// Per SQL standard, CASE NULL WHEN NULL is UNKNOWN (not true)
			if baseVal != nil {
				for _, when := range e.Whens {
					whenVal, err := EvalExpression(when.Condition, args)
					if err != nil {
						// Propagate: silently treating an erroring
						// condition as non-matching turned failing
						// DEFAULT expressions into wrong inserted values.
						return nil, err
					}
					if whenVal != nil && compareValues(baseVal, whenVal) == 0 {
						return EvalExpression(when.Result, args)
					}
				}
			}
		} else {
			// Searched CASE: CASE WHEN cond THEN result
			for _, when := range e.Whens {
				condVal, err := EvalExpression(when.Condition, args)
				if err != nil {
					// Propagate condition errors like every other
					// construct in this evaluator.
					return nil, err
				}
				if toBool(condVal) {
					return EvalExpression(when.Result, args)
				}
			}
		}
		if e.Else != nil {
			return EvalExpression(e.Else, args)
		}
		return nil, nil
	case *query.CastExpr:
		val, err := EvalExpression(e.Expr, args)
		if err != nil {
			return nil, err
		}
		return e.Apply(e.Operand(val), (&EvalContext{}).EvalCast)
	case *query.FunctionCall:
		evalArgs := make([]interface{}, len(e.Args))
		for i, arg := range e.Args {
			val, err := EvalExpression(arg, args)
			if err != nil {
				return nil, err
			}
			evalArgs[i] = val
		}
		return evalFunctionCallValue(toUpperFast(e.Name), evalArgs)
	case *query.AliasExpr:
		return EvalExpression(e.Expr, args)
	default:
		return nil, fmt.Errorf("unsupported expression type: %T", expr)
	}
}

func tokenize(text string) []string {
	// Simple tokenization - split on non-alphanumeric
	var words []string
	var current strings.Builder

	for _, r := range text {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			current.WriteRune(r)
		} else {
			if current.Len() > 0 {
				words = append(words, current.String())
				current.Reset()
			}
		}
	}
	if current.Len() > 0 {
		words = append(words, current.String())
	}

	return words
}

func intersectSorted(a, b []int64) []int64 {
	var result []int64
	i, j := 0, 0

	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			result = append(result, a[i])
			i++
			j++
		}
	}

	return result
}

func catalogCompareValues(a, b interface{}) int {
	// Handle nil cases
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	// Try numeric comparison. Bools are excluded: toFloat64 maps them to
	// 0/1, but their string-tier representation is "false"/"true", and the
	// two order differently against string values (e.g. "NaN" sits between
	// "0" and "false" byte-wise), which breaks the transitivity a sort
	// requires. Bools compare via their string form like every other
	// non-numeric value.
	_, aIsBool := a.(bool)
	_, bIsBool := b.(bool)
	aFloat, aOk := toFloat64(a)
	bFloat, bOk := toFloat64(b)
	if aOk && bOk && !aIsBool && !bIsBool {
		if aFloat < bFloat {
			return -1
		}
		if aFloat > bFloat {
			return 1
		}
		return 0
	}

	// String comparison fallback
	aStr := ValueToStringKey(a)
	bStr := ValueToStringKey(b)
	if aStr < bStr {
		return -1
	}
	if aStr > bStr {
		return 1
	}
	return 0
}

// evaluateTemporalExpr evaluates an AS OF temporal expression
// Returns the timestamp to query data as of that point in time
func (cat *Catalog) evaluateTemporalExpr(expr *query.TemporalExpr, args []interface{}) (*time.Time, error) {
	if expr == nil {
		return nil, nil
	}

	// Evaluate the timestamp expression
	val, err := EvalExpression(expr.Timestamp, args)
	if err != nil {
		return nil, err
	}

	var result time.Time

	if expr.IsSystem {
		// AS OF SYSTEM TIME 'expression'
		// Parse interval expression like '-1 hour', '-30 minutes', etc.
		switch v := val.(type) {
		case string:
			result = parseSystemTimeExpr(v)
		case time.Time:
			result = v
		default:
			result = time.Now()
		}
	} else {
		// AS OF 'timestamp'
		switch v := val.(type) {
		case string:
			// Try to parse as ISO 8601 or other common formats
			parsed, err := time.Parse(time.RFC3339, v)
			if err != nil {
				parsed, err = time.Parse("2006-01-02 15:04:05", v)
				if err != nil {
					parsed, err = time.Parse("2006-01-02", v)
					if err != nil {
						return nil, fmt.Errorf("cannot parse timestamp: %v", v)
					}
				}
			}
			result = parsed
		case time.Time:
			result = v
		default:
			return nil, fmt.Errorf("invalid timestamp type: %T", val)
		}
	}

	return &result, nil
}

// parseSystemTimeExpr parses expressions like "-1 hour", "-30 minutes", etc.
func parseSystemTimeExpr(expr string) time.Time {
	now := time.Now()

	// Absolute timestamps first, on the text as written: RFC 3339's T and
	// Z do not parse lowercased, and '2026-03-17T10:00:00Z' read as now.
	written := strings.TrimSpace(expr)
	if t, err := time.Parse(time.RFC3339Nano, written); err == nil {
		return t
	}
	if t, err := time.Parse("2006-01-02 15:04:05", written); err == nil {
		return t
	}

	// Simple parsing for common patterns
	expr = strings.TrimSpace(toLowerFast(expr))

	// Handle negative offset (past)
	if strings.HasPrefix(expr, "-") {
		expr = strings.TrimSpace(expr[1:])

		// Try to extract number and unit
		var num int
		var unit string
		if _, err := fmt.Sscanf(expr, "%d %s", &num, &unit); err != nil {
			return now
		}

		switch {
		case strings.HasPrefix(unit, "hour") || strings.HasPrefix(unit, "hr"):
			return now.Add(-time.Duration(num) * time.Hour)
		case strings.HasPrefix(unit, "minute") || strings.HasPrefix(unit, "min"):
			return now.Add(-time.Duration(num) * time.Minute)
		case strings.HasPrefix(unit, "second") || strings.HasPrefix(unit, "sec"):
			return now.Add(-time.Duration(num) * time.Second)
		case strings.HasPrefix(unit, "day"):
			return now.AddDate(0, 0, -num)
		}
	}

	// Handle positive offset (future) - less common but supported
	if strings.HasPrefix(expr, "+") {
		expr = strings.TrimSpace(expr[1:])
		var num int
		var unit string
		if _, err := fmt.Sscanf(expr, "%d %s", &num, &unit); err != nil {
			return now
		}

		switch {
		case strings.HasPrefix(unit, "hour") || strings.HasPrefix(unit, "hr"):
			return now.Add(time.Duration(num) * time.Hour)
		case strings.HasPrefix(unit, "minute") || strings.HasPrefix(unit, "min"):
			return now.Add(time.Duration(num) * time.Minute)
		}
	}

	// Default to current time
	return now
}

// applyOffsetLimit applies OFFSET and LIMIT to a result set.
//
//nolint:unused // retained for coverage and future shared offset/limit path reuse.
func applyOffsetLimit(rows [][]interface{}, offsetExpr, limitExpr query.Expression, args []interface{}) [][]interface{} {
	result := rows

	if offsetExpr != nil {
		offsetVal, err := EvalExpression(offsetExpr, args)
		if err == nil {
			if off, ok := toInt(offsetVal); ok && off > 0 {
				if int(off) < len(result) {
					result = result[off:]
				} else {
					result = nil
				}
			}
		}
	}

	if limitExpr != nil && len(result) > 0 {
		limitVal, err := EvalExpression(limitExpr, args)
		if err == nil {
			if lim, ok := toInt(limitVal); ok && lim >= 0 && int(lim) < len(result) {
				result = result[:lim]
			}
		}
	}

	return result
}

// hasSubqueriesInExpr returns true if the expression contains any subquery.
func hasSubqueriesInExpr(expr query.Expression) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *query.SubqueryExpr, *query.ExistsExpr:
		return true
	case *query.RowExpr:
		for _, item := range e.Items {
			if hasSubqueriesInExpr(item) {
				return true
			}
		}
		return false
	case *query.InExpr:
		if e.Subquery != nil {
			return true
		}
		for _, item := range e.List {
			if hasSubqueriesInExpr(item) {
				return true
			}
		}
		return hasSubqueriesInExpr(e.Expr)
	case *query.BinaryExpr:
		return hasSubqueriesInExpr(e.Left) || hasSubqueriesInExpr(e.Right)
	case *query.UnaryExpr:
		return hasSubqueriesInExpr(e.Expr)
	case *query.FunctionCall:
		if len(e.Args) > 0 && strings.EqualFold(e.Name, "RAND") {
			return true // RAND(N): one sequence in row order, not per worker
		}
		for _, arg := range e.Args {
			if hasSubqueriesInExpr(arg) {
				return true
			}
		}
		if hasSubqueriesInExpr(e.Filter) {
			return true
		}
		for _, ob := range e.OrderBy {
			if ob != nil && hasSubqueriesInExpr(ob.Expr) {
				return true
			}
		}
		return false
	case *query.WindowExpr:
		for _, arg := range e.Args {
			if hasSubqueriesInExpr(arg) {
				return true
			}
		}
		if hasSubqueriesInExpr(e.Filter) {
			return true
		}
		for _, partitionExpr := range e.PartitionBy {
			if hasSubqueriesInExpr(partitionExpr) {
				return true
			}
		}
		for _, ob := range e.OrderBy {
			if ob != nil && hasSubqueriesInExpr(ob.Expr) {
				return true
			}
		}
		return false
	case *query.CaseExpr:
		if hasSubqueriesInExpr(e.Expr) {
			return true
		}
		for _, w := range e.Whens {
			if hasSubqueriesInExpr(w.Condition) || hasSubqueriesInExpr(w.Result) {
				return true
			}
		}
		return hasSubqueriesInExpr(e.Else)
	case *query.CastExpr:
		return hasSubqueriesInExpr(e.Expr)
	case *query.BetweenExpr:
		return hasSubqueriesInExpr(e.Expr) || hasSubqueriesInExpr(e.Lower) || hasSubqueriesInExpr(e.Upper)
	case *query.LikeExpr:
		return hasSubqueriesInExpr(e.Expr) || hasSubqueriesInExpr(e.Pattern) || hasSubqueriesInExpr(e.Escape)
	case *query.IsNullExpr:
		return hasSubqueriesInExpr(e.Expr)
	case *query.IntervalExpr:
		// `INTERVAL -(SELECT ...) DAY`: the interval value is a full
		// parsePrimary expression, so a subquery can hide inside it. The
		// parallel scan paths gate on !hasSubqueries(stmt) because subquery
		// evaluation must stay on the query's goroutine (transaction state is
		// goroutine-keyed); an unvisited IntervalExpr hid that subquery from
		// the gate and broke read-your-writes on the parallel path.
		return hasSubqueriesInExpr(e.Value)
	case *query.MatchExpr:
		// `MATCH(col) AGAINST ((SELECT ...))`: the column list and the
		// pattern are both full parseExpression results, so a subquery can
		// hide in either. evaluateMatchExprLocked evaluates the pattern
		// per-row on the WHERE path; an unvisited MatchExpr hid that subquery
		// from the parallel-path gate and broke read-your-writes on worker
		// goroutines.
		for _, col := range e.Columns {
			if hasSubqueriesInExpr(col) {
				return true
			}
		}
		return hasSubqueriesInExpr(e.Pattern)
	case *query.AliasExpr:
		return hasSubqueriesInExpr(e.Expr)
	case *query.UserVarAssign:
		// Assignments run in row order on the query's goroutine, like
		// subqueries: the parallel paths would interleave them.
		return true
	default:
		return false
	}
}

// hasSubqueries returns true if the SELECT statement contains any subquery expressions.
func hasSubqueries(stmt *query.SelectStmt) bool {
	if stmt.Where != nil && hasSubqueriesInExpr(stmt.Where) {
		return true
	}
	for _, col := range stmt.Columns {
		if hasSubqueriesInExpr(col) {
			return true
		}
	}
	for _, gb := range stmt.GroupBy {
		if hasSubqueriesInExpr(gb) {
			return true
		}
	}
	if stmt.Having != nil && hasSubqueriesInExpr(stmt.Having) {
		return true
	}
	for _, ob := range stmt.OrderBy {
		if hasSubqueriesInExpr(ob.Expr) {
			return true
		}
	}
	return false
}

// processRowChunk decodes, filters, and projects a chunk of raw row values.
// It returns the projected rows and optional full rows for window functions.
func (cat *Catalog) processRowChunk(
	values [][]byte,
	table *TableDef,
	selectCols []selectColInfo,
	stmt *query.SelectStmt,
	args []interface{},
	queryTime time.Time,
	hasWindowFuncs bool,
) ([][]interface{}, [][]interface{}, error) {
	var rows [][]interface{}
	var windowFullRows [][]interface{}
	for _, valueData := range values {
		vrow, err := decodeVersionedRow(valueData, len(table.Columns))
		if err != nil {
			return nil, nil, fmt.Errorf("select chunk: failed to decode row in table %s: %w", table.Name, err)
		}
		if !vrow.Version.isVisibleAt(queryTime) {
			continue
		}
		fullRow := vrow.Data
		if stmt.Where != nil {
			matched, err := evaluateWhere(cat, fullRow, table.Columns, stmt.Where, args)
			if err != nil {
				// Match the serial scan path (filterAndProjectRow): WHERE
				// evaluation errors fail the query instead of silently
				// dropping rows.
				return nil, nil, err
			}
			if !matched {
				continue
			}
		}
		selectedRow, err := cat.projectSelectedRow(fullRow, selectCols, stmt, table, args, hasWindowFuncs)
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, selectedRow)
		if hasWindowFuncs {
			fullRowCopy := make([]interface{}, len(fullRow))
			copy(fullRowCopy, fullRow)
			windowFullRows = append(windowFullRows, fullRowCopy)
		}
	}
	return rows, windowFullRows, nil
}

// normalizeUsingJoins rewrites USING and NATURAL joins for execution:
//
//   - each gets an explicit ON condition (left.col = right.col for the
//     USING columns; NATURAL takes the columns both tables have). Only the
//     plain join pass built that condition, so grouped and aggregate joins
//     ran USING/NATURAL joins as cross joins (COUNT(*) FROM a JOIN b
//     USING (k) counted every pair);
//   - an unqualified reference to a USING column of a RIGHT or FULL join
//     reads the merged column: the right table's value for RIGHT JOIN and
//     COALESCE(left, right) for FULL JOIN. It used to bind to the left
//     table, which is NULL in rows only the right table has. The reference
//     is rewritten in the SELECT list (keeping its column name), WHERE,
//     GROUP BY, HAVING and ORDER BY; qualified references are left alone.
//
// The statement is copied, never changed in place.
func (cat *Catalog) normalizeUsingJoins(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil || stmt.From == nil {
		return stmt
	}
	needed := false
	for _, j := range stmt.Joins {
		if j != nil && j.Condition == nil && (len(j.Using) > 0 || j.Natural) {
			needed = true
			break
		}
	}
	if !needed {
		return stmt
	}
	refName := func(ref *query.TableRef) string {
		if ref.Alias != "" {
			return ref.Alias
		}
		return ref.Name
	}
	joins := make([]*query.JoinClause, len(stmt.Joins))
	copy(joins, stmt.Joins)
	// merged maps a USING column to the expression of the joined column so
	// far; a later USING (col) compares against it, not against the table
	// just before the join (NULL in rows that table did not match).
	merged := map[string]query.Expression{}
	sources := []*query.TableRef{stmt.From}
	leftColumn := func(col string) query.Expression {
		if e, ok := merged[toLowerFast(col)]; ok {
			return query.CloneExpression(e)
		}
		for i := len(sources) - 1; i >= 0; i-- {
			if def, ok := cat.resolveJoinTableDef(sources[i]); ok && def != nil {
				for _, c := range def.Columns {
					if strings.EqualFold(c.Name, col) {
						return &query.QualifiedIdentifier{Table: refName(sources[i]), Column: col}
					}
				}
			}
		}
		return &query.QualifiedIdentifier{Table: refName(sources[len(sources)-1]), Column: col}
	}
	// hidden[table][col]: columns SELECT * shows once, as the merged column.
	hidden := map[*query.TableRef]map[string]bool{}
	var usingOrder []string
	hide := func(ref *query.TableRef, col string) {
		if hidden[ref] == nil {
			hidden[ref] = map[string]bool{}
		}
		hidden[ref][toLowerFast(col)] = true
	}
	// order is the joined result's columns so far, as SELECT * lists them:
	// at each USING/NATURAL join the joined columns first, then the left
	// side's other columns, then the right side's (the right side's before
	// the left's for RIGHT JOIN), as MySQL orders them. ok is false once a
	// source's columns are unknown.
	type outCol struct {
		name string
		expr query.Expression
	}
	var order []outCol
	orderKnown := true
	tableCols := func(ref *query.TableRef) []outCol {
		def, ok := cat.resolveJoinTableDef(ref)
		if !ok || def == nil {
			orderKnown = false
			return nil
		}
		var cols []outCol
		for _, c := range def.Columns {
			if c.Hidden || c.Invisible {
				continue
			}
			cols = append(cols, outCol{c.Name, &query.QualifiedIdentifier{Table: refName(ref), Column: c.Name}})
		}
		return cols
	}
	order = tableCols(stmt.From)
	// segStart is where the current comma operand's columns start in
	// order: a comma binds less tightly than JOIN, so in FROM t1, t2
	// NATURAL JOIN t3 the natural join compares t2 with t3 only and lists
	// its columns after t1's.
	segStart := 0
	for i, j := range joins {
		if j == nil || j.Table == nil {
			break
		}
		if j.Comma {
			segStart = len(order)
		}
		using := j.Using
		rightCols := tableCols(j.Table)
		if j.Natural && len(using) == 0 && j.Condition == nil {
			if orderKnown {
				// The columns the whole left side (of this comma
				// operand) shares with the right table, in the left
				// side's order (only the table just before was compared).
				for _, l := range order[segStart:] {
					for _, r := range rightCols {
						if strings.EqualFold(l.name, r.name) {
							using = append(using, l.name)
							break
						}
					}
				}
			} else {
				using = cat.naturalJoinColumns(sources[len(sources)-1], j.Table)
			}
		}
		if orderKnown {
			if j.Condition == nil && len(using) > 0 {
				inUsing := map[string]bool{}
				for _, u := range using {
					inUsing[toLowerFast(u)] = true
				}
				rest := func(cols []outCol) []outCol {
					var out []outCol
					for _, c := range cols {
						if !inUsing[toLowerFast(c.name)] {
							out = append(out, c)
						}
					}
					return out
				}
				var joined []outCol
				before, left := order[:segStart:segStart], order[segStart:]
				first := left
				if j.Type == query.TokenRight {
					first = rightCols // a RIGHT join lists the right side's columns first
				}
				for _, c := range first {
					if inUsing[toLowerFast(c.name)] {
						var e query.Expression = &query.Identifier{Name: c.name}
						for _, b := range before {
							if strings.EqualFold(b.name, c.name) {
								// An earlier comma operand has the name too: the
								// bare name would be ambiguous, so read the
								// side the joined value comes from.
								e = query.CloneExpression(c.expr)
								break
							}
						}
						joined = append(joined, outCol{c.name, e})
					}
				}
				if j.Type == query.TokenRight {
					order = append(before, append(append(joined, rest(rightCols)...), rest(left)...)...)
				} else {
					order = append(before, append(append(joined, rest(left)...), rest(rightCols)...)...)
				}
			} else {
				order = append(order, rightCols...)
			}
		}
		if j.Condition == nil && len(using) > 0 {
			var cond query.Expression
			for _, col := range using {
				eq := &query.BinaryExpr{
					Left:     leftColumn(col),
					Operator: query.TokenEq,
					Right:    &query.QualifiedIdentifier{Table: refName(j.Table), Column: col},
				}
				if cond == nil {
					cond = eq
				} else {
					cond = &query.BinaryExpr{Left: cond, Operator: query.TokenAnd, Right: eq}
				}
			}
			for _, col := range using {
				if _, seen := merged[toLowerFast(col)]; !seen {
					usingOrder = append(usingOrder, col)
				}
				for _, src := range sources {
					if def, ok := cat.resolveJoinTableDef(src); ok && def != nil && def.GetColumnIndex(col) >= 0 {
						hide(src, col)
					}
				}
				hide(j.Table, col)
				right := &query.QualifiedIdentifier{Table: refName(j.Table), Column: col}
				switch j.Type {
				case query.TokenRight:
					merged[toLowerFast(col)] = right
				case query.TokenFull:
					merged[toLowerFast(col)] = &query.FunctionCall{Name: "COALESCE", Args: []query.Expression{leftColumn(col), right}}
				default:
					merged[toLowerFast(col)] = leftColumn(col)
				}
			}
			cp := *j
			cp.Condition = cond
			cp.Using = using
			cp.Natural = false
			joins[i] = &cp
		}
		sources = append(sources, j.Table)
	}
	out := *stmt
	out.Joins = joins
	stmt = &out
	if len(merged) == 0 {
		return stmt
	}
	if orderKnown {
		var expanded []query.Expression
		for _, c := range order {
			expanded = append(expanded, c.expr)
		}
		stmt.Columns = replaceBareStar(stmt.Columns, expanded)
	} else {
		stmt.Columns = cat.expandUsingStar(stmt.Columns, sources, hidden, usingOrder)
	}
	sub := func(e query.Expression) query.Expression {
		if e == nil {
			return nil
		}
		return substituteAliasesIn(e, merged)
	}
	cp := *stmt
	cp.Columns = make([]query.Expression, len(stmt.Columns))
	for i, col := range stmt.Columns {
		if id, ok := col.(*query.Identifier); ok {
			if expr, ok := merged[toLowerFast(id.Name)]; ok {
				cp.Columns[i] = &query.AliasExpr{Expr: expr, Alias: id.Name}
				continue
			}
		}
		if ae, ok := col.(*query.AliasExpr); ok {
			cp.Columns[i] = &query.AliasExpr{Expr: sub(ae.Expr), Alias: ae.Alias}
			continue
		}
		cp.Columns[i] = sub(col)
	}
	cp.Where = sub(stmt.Where)
	cp.Having = sub(stmt.Having)
	if len(stmt.GroupBy) > 0 {
		cp.GroupBy = make([]query.Expression, len(stmt.GroupBy))
		for i, g := range stmt.GroupBy {
			cp.GroupBy[i] = sub(g)
		}
	}
	if len(stmt.OrderBy) > 0 {
		cp.OrderBy = make([]*query.OrderByExpr, len(stmt.OrderBy))
		for i, ob := range stmt.OrderBy {
			o := *ob
			o.Expr = sub(ob.Expr)
			cp.OrderBy[i] = &o
		}
	}
	// Nested queries read an unqualified merged name as the merged column
	// too (catalog_using_nested.go).
	return cat.rewriteMergedNamesInSubqueries(&cp, cat.mergedNamesForSubqueries(stmt, merged))
}

// replaceBareStar replaces the first unqualified * of columns by expanded.
func replaceBareStar(columns, expanded []query.Expression) []query.Expression {
	for i, col := range columns {
		if st, ok := col.(*query.StarExpr); ok && st.Table == "" {
			out := make([]query.Expression, 0, len(columns)-1+len(expanded))
			out = append(out, columns[:i]...)
			out = append(out, expanded...)
			return append(out, columns[i+1:]...)
		}
	}
	return columns
}

// naturalJoinColumns returns the column names left and right have in
// common, in left's order, or nil when either side's columns are unknown.
func (cat *Catalog) naturalJoinColumns(left, right *query.TableRef) []string {
	ldef, ok := cat.resolveJoinTableDef(left)
	if !ok || ldef == nil {
		return nil
	}
	rdef, ok := cat.resolveJoinTableDef(right)
	if !ok || rdef == nil {
		return nil
	}
	var common []string
	for _, lc := range ldef.Columns {
		for _, rc := range rdef.Columns {
			if strings.EqualFold(lc.Name, rc.Name) {
				common = append(common, lc.Name)
				break
			}
		}
	}
	return common
}

// expandUsingStar expands a bare SELECT * over USING/NATURAL joins the
// standard way: each merged column once, first, then every table's other
// columns. It used to list the joined column of both tables. A source whose
// columns are unknown leaves the star alone.
func (cat *Catalog) expandUsingStar(columns []query.Expression, sources []*query.TableRef, hidden map[*query.TableRef]map[string]bool, usingOrder []string) []query.Expression {
	starAt := -1
	for i, col := range columns {
		if st, ok := col.(*query.StarExpr); ok && st.Table == "" {
			starAt = i
			break
		}
	}
	if starAt < 0 {
		return columns
	}
	var expanded []query.Expression
	for _, col := range usingOrder {
		expanded = append(expanded, &query.Identifier{Name: col})
	}
	for _, src := range sources {
		def, ok := cat.resolveJoinTableDef(src)
		if !ok || def == nil {
			return columns
		}
		name := src.Name
		if src.Alias != "" {
			name = src.Alias
		}
		for _, c := range def.Columns {
			if hidden[src][toLowerFast(c.Name)] {
				continue
			}
			expanded = append(expanded, &query.QualifiedIdentifier{Table: name, Column: c.Name})
		}
	}
	out := make([]query.Expression, 0, len(columns)-1+len(expanded))
	out = append(out, columns[:starAt]...)
	out = append(out, expanded...)
	return append(out, columns[starAt+1:]...)
}

// joinTables is the tables q joins after its FROM.
func joinTables(q *query.SelectStmt) []*query.TableRef {
	out := make([]*query.TableRef, 0, len(q.Joins))
	for _, j := range q.Joins {
		if j != nil {
			out = append(out, j.Table)
		}
	}
	return out
}

// partitionFolds are the folds of a COLUMNS partitioning's columns, nil
// when none folds.
func (t *TableDef) partitionFolds() []foldKind {
	info := t.Partition
	if info == nil || !info.ColumnsForm {
		return nil
	}
	cols := info.Columns
	if len(cols) == 0 && info.Column != "" {
		cols = []string{info.Column}
	}
	var folds []foldKind
	any := false
	for _, name := range cols {
		k := foldNone
		if idx := t.GetColumnIndex(name); idx >= 0 {
			k = columnFoldKind(&t.Columns[idx])
		}
		any = any || k != foldNone
		folds = append(folds, k)
	}
	if !any {
		return nil
	}
	return folds
}

// foldPartitionText folds a text value; other values are kept.
func foldPartitionText(k foldKind, v interface{}) interface{} {
	switch v.(type) {
	case string, StringBox, []byte:
		if s, ok := v.(string); ok && s == maxValueBound {
			return v
		}
		return k.fold(v)
	}
	return v
}

func foldPartitionTuple(folds []foldKind, vals []interface{}) []interface{} {
	if folds == nil {
		return vals
	}
	out := make([]interface{}, len(vals))
	for i, v := range vals {
		out[i] = v
		if i < len(folds) {
			out[i] = foldPartitionText(folds[i], v)
		}
	}
	return out
}

// foldedListKeyEqual compares two text partitionValueKeys folded.
func foldedListKeyEqual(k foldKind, a, b string) bool {
	if k == foldNone || !strings.HasPrefix(a, "S:") || !strings.HasPrefix(b, "S:") {
		return false
	}
	return k.foldString(a[2:]) == k.foldString(b[2:])
}

func foldedTupleKeysEqual(folds []foldKind, a, b string) bool {
	as, bs := strings.Split(a, "\x1f"), strings.Split(b, "\x1f")
	if len(as) != len(bs) {
		return false
	}
	for i := range as {
		if as[i] == bs[i] {
			continue
		}
		if i >= len(folds) || !foldedListKeyEqual(folds[i], as[i], bs[i]) {
			return false
		}
	}
	return true
}
