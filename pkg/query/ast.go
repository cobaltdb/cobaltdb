package query

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Node is the base interface for all AST nodes
type Node interface {
	nodeType() string
}

// Statement is the base interface for all SQL statements
type Statement interface {
	Node
	statementNode()
}

// Expression is the base interface for all expressions
type Expression interface {
	Node
	expressionNode()
	Evaluate(Evaluator) (interface{}, error)
	// AcceptVisitor dispatches to the appropriate visitor method
	AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{}
}

// ExpressionVisitor defines the visitor pattern interface for traversing Expression AST nodes.
// Each method corresponds to an expression type. Return value allows visitors to short-circuit
// or transform the AST during traversal.
type ExpressionVisitor interface {
	// Visit methods return the modified expression (for transforms) or the original (for traversal).
	// To skip children, return nil. To continue traversal, return the expression unchanged.
	VisitBinaryExpr(expr *BinaryExpr, ctx interface{}) interface{}
	VisitUnaryExpr(expr *UnaryExpr, ctx interface{}) interface{}
	VisitFunctionCall(expr *FunctionCall, ctx interface{}) interface{}
	VisitIdentifier(expr *Identifier, ctx interface{}) interface{}
	VisitQualifiedIdentifier(expr *QualifiedIdentifier, ctx interface{}) interface{}
	VisitColumnRef(expr *ColumnRef, ctx interface{}) interface{}
	VisitStringLiteral(expr *StringLiteral, ctx interface{}) interface{}
	VisitNumberLiteral(expr *NumberLiteral, ctx interface{}) interface{}
	VisitBooleanLiteral(expr *BooleanLiteral, ctx interface{}) interface{}
	VisitNullLiteral(expr *NullLiteral, ctx interface{}) interface{}
	VisitVectorLiteral(expr *VectorLiteral, ctx interface{}) interface{}
	VisitPlaceholder(expr *PlaceholderExpr, ctx interface{}) interface{}
	VisitInExpr(expr *InExpr, ctx interface{}) interface{}
	VisitBetweenExpr(expr *BetweenExpr, ctx interface{}) interface{}
	VisitLikeExpr(expr *LikeExpr, ctx interface{}) interface{}
	VisitIsNullExpr(expr *IsNullExpr, ctx interface{}) interface{}
	VisitCastExpr(expr *CastExpr, ctx interface{}) interface{}
	VisitCaseExpr(expr *CaseExpr, ctx interface{}) interface{}
	VisitSubqueryExpr(expr *SubqueryExpr, ctx interface{}) interface{}
	VisitExistsExpr(expr *ExistsExpr, ctx interface{}) interface{}
	VisitStarExpr(expr *StarExpr, ctx interface{}) interface{}
	VisitJSONPathExpr(expr *JSONPathExpr, ctx interface{}) interface{}
	VisitJSONContainsExpr(expr *JSONContainsExpr, ctx interface{}) interface{}
	VisitAliasExpr(expr *AliasExpr, ctx interface{}) interface{}
	VisitMatchExpr(expr *MatchExpr, ctx interface{}) interface{}
	VisitWindowExpr(expr *WindowExpr, ctx interface{}) interface{}
	VisitWindowSpec(expr *WindowSpec, ctx interface{}) interface{}
}

// Walk traverses an Expression AST, calling the appropriate visitor method for each node.
// The ctx parameter is passed through to visitor methods and can carry state.
// If a visitor method returns a non-nil expression, Walk uses it instead of the original
// (enabling in-place transformations). If a visitor method returns nil, children are skipped.
func Walk(expr Expression, v ExpressionVisitor, ctx interface{}) {
	if expr == nil {
		return
	}
	result := expr.AcceptVisitor(v, ctx)
	if result == nil {
		return // visitor chose to skip children
	}
	walkChildren(result, v, ctx)
}

// walkChildren recursively walks the children of a visited expression node.
// This is called after AcceptVisitor; the returned expression may be transformed.
func walkChildren(expr interface{}, v ExpressionVisitor, ctx interface{}) {
	switch e := expr.(type) {
	case *BinaryExpr:
		Walk(e.Left, v, ctx)
		Walk(e.Right, v, ctx)
	case *UnaryExpr:
		Walk(e.Expr, v, ctx)
	case *FunctionCall:
		for _, arg := range e.Args {
			Walk(arg, v, ctx)
		}
		Walk(e.Filter, v, ctx)
		for _, ob := range e.OrderBy {
			if ob != nil {
				Walk(ob.Expr, v, ctx)
			}
		}
	case *WindowExpr:
		walkFrame(e.Frame, v, ctx)
		for _, arg := range e.Args {
			Walk(arg, v, ctx)
		}
		Walk(e.Filter, v, ctx)
		for _, partitionExpr := range e.PartitionBy {
			Walk(partitionExpr, v, ctx)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				Walk(ob.Expr, v, ctx)
			}
		}
	case *WindowSpec:
		walkFrame(e.Frame, v, ctx)
		for _, partitionExpr := range e.PartitionBy {
			Walk(partitionExpr, v, ctx)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				Walk(ob.Expr, v, ctx)
			}
		}
	case *IntervalExpr:
		Walk(e.Value, v, ctx)
	case *UserVarAssign:
		Walk(e.Value, v, ctx)
	case *RowExpr:
		for _, item := range e.Items {
			Walk(item, v, ctx)
		}
	case *InExpr:
		Walk(e.Expr, v, ctx)
		if e.Subquery != nil {
			WalkSelectStmt(e.Subquery, v, ctx)
		} else {
			for _, item := range e.List {
				Walk(item, v, ctx)
			}
		}
	case *BetweenExpr:
		Walk(e.Expr, v, ctx)
		Walk(e.Lower, v, ctx)
		Walk(e.Upper, v, ctx)
	case *LikeExpr:
		Walk(e.Expr, v, ctx)
		Walk(e.Pattern, v, ctx)
		if e.Escape != nil {
			Walk(e.Escape, v, ctx)
		}
	case *IsNullExpr:
		Walk(e.Expr, v, ctx)
	case *CastExpr:
		Walk(e.Expr, v, ctx)
	case *CaseExpr:
		if e.Expr != nil {
			Walk(e.Expr, v, ctx)
		}
		for _, w := range e.Whens {
			Walk(w.Condition, v, ctx)
			Walk(w.Result, v, ctx)
		}
		if e.Else != nil {
			Walk(e.Else, v, ctx)
		}
	case *SubqueryExpr:
		if e.Query != nil {
			WalkSelectStmt(e.Query, v, ctx)
		}
	case *ExistsExpr:
		if e.Subquery != nil {
			WalkSelectStmt(e.Subquery, v, ctx)
		}
	case *AliasExpr:
		Walk(e.Expr, v, ctx)
	case *JSONPathExpr:
		Walk(e.Column, v, ctx)
	case *JSONContainsExpr:
		Walk(e.Column, v, ctx)
		Walk(e.Value, v, ctx)
	case *MatchExpr:
		for _, col := range e.Columns {
			Walk(col, v, ctx)
		}
		Walk(e.Pattern, v, ctx)
	}
}

func walkFrame(frame *WindowFrame, v ExpressionVisitor, ctx interface{}) {
	if frame == nil {
		return
	}
	for _, bound := range []*WindowFrameBound{frame.Start, frame.End} {
		if bound != nil && bound.Param != nil {
			Walk(bound.Param, v, ctx)
		}
	}
}

func walkDerivedStatement(stmt Statement, v ExpressionVisitor, ctx interface{}) {
	switch q := stmt.(type) {
	case *SelectStmt:
		WalkSelectStmt(q, v, ctx)
	case *SelectStmtWithCTE:
		for _, cte := range q.CTEs {
			if cte != nil {
				walkDerivedStatement(cte.Query, v, ctx)
			}
		}
		WalkSelectStmt(q.Select, v, ctx)
	case *UnionStmt:
		walkDerivedStatement(q.Left, v, ctx)
		walkDerivedStatement(q.Right, v, ctx)
		for _, ob := range q.OrderBy {
			if ob != nil {
				Walk(ob.Expr, v, ctx)
			}
		}
		Walk(q.Limit, v, ctx)
		Walk(q.Offset, v, ctx)
	}
}

func walkTableSource(ref *TableRef, v ExpressionVisitor, ctx interface{}) {
	if ref == nil {
		return
	}
	switch {
	case ref.JSONTable != nil:
		Walk(ref.JSONTable.Expr, v, ctx)
	case ref.JoinGroup != nil:
		WalkSelectStmt(ref.JoinGroup, v, ctx)
	case ref.Subquery != nil:
		WalkSelectStmt(ref.Subquery, v, ctx)
	case ref.SubqueryStmt != nil:
		walkDerivedStatement(ref.SubqueryStmt, v, ctx)
	}
}

// WalkSelectStmt walks all expressions in a SELECT statement.
func WalkSelectStmt(stmt *SelectStmt, v ExpressionVisitor, ctx interface{}) {
	if stmt == nil {
		return
	}
	for _, col := range stmt.Columns {
		Walk(col, v, ctx)
	}
	walkTableSource(stmt.From, v, ctx)
	if stmt.AsOf != nil {
		Walk(stmt.AsOf.Timestamp, v, ctx)
	}
	for _, j := range stmt.Joins {
		if j == nil {
			continue
		}
		walkTableSource(j.Table, v, ctx)
		Walk(j.Condition, v, ctx)
	}
	if stmt.Where != nil {
		Walk(stmt.Where, v, ctx)
	}
	for _, gb := range stmt.GroupBy {
		Walk(gb, v, ctx)
	}
	if stmt.Having != nil {
		Walk(stmt.Having, v, ctx)
	}
	for _, ob := range stmt.OrderBy {
		Walk(ob.Expr, v, ctx)
	}
	if stmt.Limit != nil {
		Walk(stmt.Limit, v, ctx)
	}
	if stmt.Offset != nil {
		Walk(stmt.Offset, v, ctx)
	}
	if stmt.Locking != nil {
		Walk(stmt.Locking.WaitValue, v, ctx)
	}
}

// AcceptVisitor implementations for all Expression types
func (e *BinaryExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitBinaryExpr(e, ctx)
}
func (e *UnaryExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitUnaryExpr(e, ctx)
}
func (e *FunctionCall) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitFunctionCall(e, ctx)
}
func (e *Identifier) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitIdentifier(e, ctx)
}
func (e *QualifiedIdentifier) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitQualifiedIdentifier(e, ctx)
}
func (e *ColumnRef) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitColumnRef(e, ctx)
}
func (e *StringLiteral) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitStringLiteral(e, ctx)
}
func (e *NumberLiteral) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitNumberLiteral(e, ctx)
}
func (e *BooleanLiteral) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitBooleanLiteral(e, ctx)
}
func (e *NullLiteral) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitNullLiteral(e, ctx)
}
func (e *VectorLiteral) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitVectorLiteral(e, ctx)
}
func (e *PlaceholderExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitPlaceholder(e, ctx)
}
func (e *InExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitInExpr(e, ctx)
}
func (e *BetweenExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitBetweenExpr(e, ctx)
}
func (e *LikeExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitLikeExpr(e, ctx)
}
func (e *IsNullExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitIsNullExpr(e, ctx)
}
func (e *CastExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitCastExpr(e, ctx)
}
func (e *CaseExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitCaseExpr(e, ctx)
}
func (e *SubqueryExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitSubqueryExpr(e, ctx)
}
func (e *ExistsExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitExistsExpr(e, ctx)
}
func (e *StarExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitStarExpr(e, ctx)
}
func (e *JSONPathExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitJSONPathExpr(e, ctx)
}
func (e *JSONContainsExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitJSONContainsExpr(e, ctx)
}
func (e *AliasExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitAliasExpr(e, ctx)
}
func (e *MatchExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitMatchExpr(e, ctx)
}
func (e *WindowExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitWindowExpr(e, ctx)
}
func (e *WindowSpec) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitWindowSpec(e, ctx)
}

// Evaluator is implemented by the catalog to evaluate expression AST nodes.
// Defined in the query package to avoid circular dependencies.
type Evaluator interface {
	EvalBinaryExpr(left, right interface{}, op TokenType) (interface{}, error)
	EvalUnaryExpr(val interface{}, op TokenType) (interface{}, error)
	EvalIdentifier(name string) (interface{}, error)
	EvalQualifiedIdentifier(table, column string) (interface{}, error)
	EvalPlaceholder(index int) (interface{}, error)
	EvalLike(val, pattern, escape interface{}, not bool) (interface{}, error)
	EvalIn(val interface{}, list []interface{}, not bool) (interface{}, error)
	EvalInSubquery(val interface{}, q *SelectStmt, not bool) (interface{}, error)
	EvalBetween(val, lower, upper interface{}, not bool) (interface{}, error)
	EvalIsNull(val interface{}, not bool) (bool, error)
	EvalFunctionCall(name string, args []interface{}, distinct bool) (interface{}, error)
	EvalAlias(inner interface{}) (interface{}, error)
	EvalCase(expr interface{}, whens [][2]interface{}, elseVal interface{}) (interface{}, error)
	EvalCast(val interface{}, dataType TokenType) (interface{}, error)
	EvalSubquery(q *SelectStmt) (interface{}, error)
	EvalExists(q *SelectStmt, not bool) (bool, error)
	EvalJSONPath(jsonVal interface{}, path string, asText bool) (interface{}, error)
	EvalJSONContains(jsonVal, val interface{}) (bool, error)
	EvalMatch(expr *MatchExpr, row []interface{}) (interface{}, error)
	EvalStar(table string) (interface{}, error)
	EvalColumnRef(table, column string) (interface{}, error)
	EvalWindow(w *WindowExpr) (interface{}, error)
}

// TemporalExpr represents AS OF expression for temporal queries
type TemporalExpr struct {
	Timestamp Expression // Literal timestamp or expression like '2024-01-15'
	IsSystem  bool       // True for AS OF SYSTEM TIME expr
}

// SelectStmt represents a SELECT statement
type SelectStmt struct {
	Distinct bool
	Columns  []Expression
	From     *TableRef
	Joins    []*JoinClause
	Where    Expression
	GroupBy  []Expression
	Rollup   bool // GROUP BY ... WITH ROLLUP
	Having   Expression
	OrderBy  []*OrderByExpr
	Limit    Expression
	Offset   Expression
	AsOf     *TemporalExpr // AS OF clause for temporal queries
	Locking  *SelectLockingClause
	// CalcFoundRows is MySQL's SQL_CALC_FOUND_ROWS: FOUND_ROWS() then
	// reports the row count without LIMIT/OFFSET.
	CalcFoundRows bool
	// ColumnText holds, per select item, the text MySQL names an unaliased
	// expression's result column after (COUNT(id), a + 1, 'x' as x); ""
	// for aliased items and column references. Nil when not recorded.
	ColumnText []string
	// Into lists the variables of SELECT ... INTO v[, v] (stored program
	// variables or @user variables).
	Into []string
	// Outfile is SELECT ... INTO OUTFILE 'file' [FIELDS ...] [LINES ...]
	// or INTO DUMPFILE 'file' (nil otherwise).
	Outfile *OutfileClause
	// OuterAggregates marks a nested query that holds, itself or in a
	// query nested in it, an aggregate set FunctionCall.OuterAggregate.
	OuterAggregates bool
}

func (s *SelectStmt) nodeType() string { return "SelectStmt" }
func (s *SelectStmt) statementNode()   {}

// SelectLockingClause represents SELECT ... FOR UPDATE/SHARE.
type SelectLockingClause struct {
	Mode       string
	Targets    []string
	WaitPolicy string
	WaitValue  Expression
}

// SetOpType represents the type of set operation
type SetOpType int

const (
	SetOpUnion     SetOpType = iota // UNION
	SetOpIntersect                  // INTERSECT
	SetOpExcept                     // EXCEPT
)

// UnionStmt represents a UNION/INTERSECT/EXCEPT of multiple SELECT statements
type UnionStmt struct {
	Left    Statement // SelectStmt or UnionStmt
	Right   Statement // SelectStmt or UnionStmt (right nesting expresses INTERSECT precedence)
	All     bool      // ALL variant (no deduplication)
	Op      SetOpType // UNION, INTERSECT, or EXCEPT
	OrderBy []*OrderByExpr
	Limit   Expression
	Offset  Expression
}

func (s *UnionStmt) nodeType() string { return "UnionStmt" }
func (s *UnionStmt) statementNode()   {}

// ConflictAction specifies behavior on constraint conflict
type ConflictAction int

const (
	ConflictAbort    ConflictAction = iota // Default: abort on conflict
	ConflictReplace                        // INSERT OR REPLACE: replace existing row
	ConflictIgnore                         // INSERT OR IGNORE: skip conflicting row
	ConflictRollback                       // INSERT OR ROLLBACK: rollback active transaction on conflict
)

// InsertStmt represents an INSERT statement
type InsertStmt struct {
	// Delayed is "INSERT" or "REPLACE" for a statement written with
	// DELAYED, which MySQL runs as the plain statement with warning 3005.
	Delayed string
	Table   string
	Columns []string
	Values  [][]Expression
	Select  *SelectStmt // For INSERT INTO ... SELECT ...
	// WithSelect is the source of INSERT ... WITH cte AS (...) SELECT and
	// WITH cte AS (...) INSERT ... SELECT; the engine runs it first.
	WithSelect     *SelectStmtWithCTE
	ConflictAction ConflictAction    // OR REPLACE / OR IGNORE / OR ROLLBACK
	OnConflict     *OnConflictClause // ON CONFLICT (...) DO NOTHING|UPDATE
	Returning      []Expression      // RETURNING clause expressions
	// Partitions: INSERT INTO t PARTITION (p, ...); a row routed to
	// another partition fails (1748).
	Partitions []string
}

// OnConflictClause represents `ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ...`.
// DoUpdate == nil means DO NOTHING; otherwise it holds the UPDATE assignments.
type OnConflictClause struct {
	Columns  []string // conflict target columns (optional)
	DoUpdate []*SetClause
	// Where limits DO UPDATE to conflicting rows it holds for; for the
	// others the row is skipped, like DO NOTHING.
	Where Expression
	// RowAlias names the proposed row in DO UPDATE, like EXCLUDED: MySQL
	// 8.0.19's INSERT ... VALUES (...) AS new ON DUPLICATE KEY UPDATE
	// c = new.c.
	RowAlias string
	// RowColumns renames the proposed row's columns, by position:
	// VALUES (...) AS new(a, b) ... UPDATE c = b (MySQL 8.0.19).
	RowColumns []string
	// DuplicateKey marks MySQL's ON DUPLICATE KEY UPDATE, which reports
	// 2 affected rows for a row it updates.
	DuplicateKey bool
}

func (s *InsertStmt) nodeType() string { return "InsertStmt" }
func (s *InsertStmt) statementNode()   {}

// UpdateStmt represents an UPDATE statement
type UpdateStmt struct {
	// Ignore is UPDATE IGNORE: rows whose change fails a duplicate key or
	// foreign key are left unchanged instead of failing the statement.
	Ignore    bool
	Table     string // Target table to update
	Alias     string // Optional target table alias
	Set       []*SetClause
	From      *TableRef // Optional FROM clause for UPDATE with JOIN
	Joins     []*JoinClause
	Where     Expression
	Returning []Expression // RETURNING clause expressions
	// OrderBy and Limit (MySQL single-table UPDATE ... ORDER BY ... LIMIT n)
	// pick which matching rows are changed.
	OrderBy []*OrderByExpr
	Limit   Expression
	// ReadOrder marks an OrderBy the catalog gave the statement: the
	// order MySQL reads its rows in, whose unique keys are checked as
	// each row is written.
	ReadOrder bool
	// With holds the CTEs of WITH RECURSIVE ... UPDATE (Select nil): the
	// engine materializes them and inlines the results before the
	// statement runs (non-recursive CTEs are inlined by the parser).
	With *SelectStmtWithCTE
	// Partitions: UPDATE t PARTITION (p, ...) changes only those
	// partitions' rows.
	Partitions []string
	// PartitionSet keeps Partitions once the engine has turned them into
	// a condition: a row the UPDATE moves must stay in them (1748).
	PartitionSet []string
}

func (s *UpdateStmt) nodeType() string { return "UpdateStmt" }
func (s *UpdateStmt) statementNode()   {}

// SetClause represents a column assignment in UPDATE
type SetClause struct {
	Column string
	Value  Expression
	// Table is the qualifier of SET t.col = ...: in a multi-table UPDATE
	// it names the table (or alias) the column belongs to.
	Table string
}

// DeleteStmt represents a DELETE statement
type DeleteStmt struct {
	// Ignore is DELETE IGNORE: rows a foreign key keeps are left.
	Ignore bool
	// With: WITH RECURSIVE ... DELETE, as UpdateStmt.With.
	With  *SelectStmtWithCTE
	Table string      // Target table to delete from
	Alias string      // Optional table alias
	Using []*TableRef // USING clause for DELETE with JOIN
	// Joins are the JOIN clauses of a multi-table DELETE, with their type
	// and ON condition; each Joins[i].Table is also listed in Using.
	Joins     []*JoinClause
	Where     Expression
	Returning []Expression // RETURNING clause expressions
	// OrderBy and Limit (MySQL single-table DELETE ... ORDER BY ... LIMIT n)
	// pick which matching rows are deleted.
	OrderBy []*OrderByExpr
	Limit   Expression
	// Truncate marks TRUNCATE [TABLE] t, run as a DELETE of every row
	// that then restarts AUTO_INCREMENT.
	Truncate bool
	// ExtraTargets are the other tables (names or aliases) of a multi-table
	// DELETE a, b FROM a JOIN b ...: their joined rows are deleted too.
	ExtraTargets []string
	// KeepFrom marks a multi-table DELETE whose first FROM table (Table) is
	// not a target: DELETE b FROM a, b ... deletes only ExtraTargets' rows.
	KeepFrom bool
	// Partitions: DELETE FROM t PARTITION (p, ...) deletes only those
	// partitions' rows.
	Partitions []string
}

func (s *DeleteStmt) nodeType() string { return "DeleteStmt" }
func (s *DeleteStmt) statementNode()   {}

// PartitionType represents the type of partitioning
type PartitionType int

const (
	PartitionTypeNone PartitionType = iota
	PartitionTypeRange
	PartitionTypeList
	PartitionTypeHash
	PartitionTypeKey
)

// PartitionDef represents table partitioning definition
type PartitionDef struct {
	Type          PartitionType
	Column        string             // Column to partition by
	Expression    Expression         // Optional expression for partitioning
	Partitions    []*SinglePartition // Individual partition definitions
	NumPartitions int                // For HASH/KEY partitioning
	Columns       bool               // RANGE COLUMNS / LIST COLUMNS
	// ColumnList holds every column of RANGE/LIST COLUMNS (a, b) and KEY
	// (a, b) when there are several (Column is the first).
	ColumnList []string
	// Linear: LINEAR HASH / LINEAR KEY; Algorithm: KEY ALGORITHM = n.
	Linear    bool
	Algorithm int
}

// SinglePartition represents a single partition definition
type SinglePartition struct {
	Name   string
	Values []Expression // For RANGE/LIST (e.g., LESS THAN (100), IN (1,2,3))
	In     bool         // VALUES IN (...): a LIST partition's values
	// Comment, MaxRows and MinRows are the partition's COMMENT, MAX_ROWS
	// and MIN_ROWS options (MaxRows/MinRows as written, "" when absent),
	// kept for SHOW CREATE TABLE and information_schema.PARTITIONS.
	Comment string
	MaxRows string
	MinRows string
}

// CreateTableStmt represents a CREATE TABLE statement
type CreateTableStmt struct {
	// MultiplePrimaryKey: a second primary key was defined (MySQL's
	// 1068), after the first MultiplePrimaryKeyAt entries of KeyOrder;
	// the engine reports it when its key checks reach that position, as
	// MySQL prepares keys in definition order (an earlier 1061 or 1089
	// comes first).
	MultiplePrimaryKey   bool
	MultiplePrimaryKeyAt int
	IfNotExists          bool
	Temporary            bool
	Table                string
	Columns              []*ColumnDef
	PrimaryKey           []string // Table-level PRIMARY KEY (col1, col2, ...) for composite PK
	// PrimaryKeyOptions are the table-level PRIMARY KEY's key part options
	// ("(100)" for id(100)), as TableIndexDef.ColumnOptions.
	PrimaryKeyOptions []string
	ForeignKeys       []*ForeignKeyDef
	Partition         *PartitionDef // Table partitioning definition
	AsSelect          Statement     // CREATE TABLE ... AS SELECT ... (CTAS); nil otherwise
	// UniqueConstraints holds table-level UNIQUE (col, ...) constraint column sets.
	UniqueConstraints      [][]string
	NamedUniqueConstraints []UniqueConstraintDef
	CheckConstraints       []CheckConstraintDef
	// Indexes are MySQL in-table KEY/INDEX definitions (non-unique; UNIQUE
	// KEY becomes a unique constraint).
	Indexes []TableIndexDef
	// KeyOrder lists the statement's keys in definition order, which
	// MySQL names unnamed keys in: "c:<column>" (column-level UNIQUE),
	// "u:<i>" (UniqueConstraints[i]), "n:<i>" (NamedUniqueConstraints[i]),
	// "k:<i>" (Indexes[i]), "f:<i>" (ForeignKeys[i], whose generated index
	// MySQL lists where the key is defined).
	KeyOrder []string // "p:" marks a table-level PRIMARY KEY
	// AutoIncrementStart is the AUTO_INCREMENT=N table option (0 = unset).
	AutoIncrementStart int64
	// LikeTable is the source of CREATE TABLE name LIKE source.
	LikeTable string
	// Engine is the ENGINE table option as written ("" without one).
	Engine string
	// Collation is the table's default collation: the COLLATE table
	// option, or the default collation of its CHARSET option (lowercased);
	// "" when neither is given.
	Collation string
	// Comment is the COMMENT='text' table option.
	Comment string
	// RowFormat is the ROW_FORMAT table option (upper case), echoed by
	// SHOW CREATE TABLE; storage does not depend on it.
	RowFormat string
	// Options are the other table options MySQL echoes but storage does
	// not use (MAX_ROWS, PACK_KEYS, KEY_BLOCK_SIZE, ...): upper-case name
	// to value as given, "" for DEFAULT (catalog_table_options.go).
	Options map[string]string
}

// TableIndexDef is a KEY/INDEX definition inside CREATE TABLE.
type TableIndexDef struct {
	Name     string
	Columns  []string
	FullText bool // FULLTEXT KEY
	Spatial  bool // SPATIAL KEY: kept as an ordinary index, shown as SPATIAL
	// ColumnOptions are the key part options per column ("(10)", " DESC";
	// nil when none), kept for SHOW CREATE TABLE.
	ColumnOptions []string
	Comment       string // COMMENT 'text' of the key
	Invisible     bool   // INVISIBLE: kept, not used by the optimizer
	Parser        string // FULLTEXT ... WITH PARSER name
}

func (s *CreateTableStmt) nodeType() string { return "CreateTableStmt" }
func (s *CreateTableStmt) statementNode()   {}

type UniqueConstraintDef struct {
	Name          string
	Columns       []string
	ColumnOptions []string // as TableIndexDef.ColumnOptions
	Comment       string   // COMMENT 'text' of the key
	Invisible     bool     // INVISIBLE
}

type CheckConstraintDef struct {
	Name        string
	Expr        Expression
	NotEnforced bool // declared NOT ENFORCED: kept, not checked
	Seq         int  // position among the statement's checks (ColumnDef.CheckSeq)
}

// CreateForeignTableStmt represents a CREATE FOREIGN TABLE statement
type CreateForeignTableStmt struct {
	IfNotExists bool
	Table       string
	Columns     []*ColumnDef
	Wrapper     string
	Options     map[string]string
}

func (s *CreateForeignTableStmt) nodeType() string { return "CreateForeignTableStmt" }
func (s *CreateForeignTableStmt) statementNode()   {}

// DropTableStmt represents a DROP TABLE statement
type DropTableStmt struct {
	IfExists  bool
	Table     string
	More      []string // DROP TABLE a, b, c: the tables after the first
	Temporary bool     // DROP TEMPORARY TABLE: temporary tables only
}

func (s *DropTableStmt) nodeType() string { return "DropTableStmt" }
func (s *DropTableStmt) statementNode()   {}

// CreateIndexStmt represents a CREATE INDEX statement
type CreateIndexStmt struct {
	IfNotExists bool
	Index       string
	Table       string
	Columns     []string
	Unique      bool
	Spatial     bool // CREATE SPATIAL INDEX / SPATIAL KEY
	// ColumnOptions are the key part options per column ("(10)",
	// " DESC", "(10) DESC"; nil when none): the whole value is indexed in
	// ascending order, and the options are kept for SHOW CREATE TABLE,
	// SHOW INDEX and dumps.
	ColumnOptions []string
	// Comment is the index's COMMENT 'text' (Index_comment).
	Comment string
	// Invisible: CREATE INDEX ... INVISIBLE (MySQL 8): maintained and
	// enforced, but not used by the optimizer.
	Invisible bool
	// Hidden is set by the engine only (never parsed): an index it keeps
	// for a constraint, left out of SHOW INDEX, SHOW CREATE TABLE and dumps.
	Hidden bool
	// Implicit is set by the engine only: the index of a foreign key that
	// no index served (catalog.IndexDef.Implicit).
	Implicit bool
	// KeyName is set by the engine only: the index's name within its
	// table when Index (catalog-wide) differs (catalog.IndexDef.KeyName).
	KeyName string
	// Seq is set by the engine only: the creation number to keep
	// (catalog.IndexDef.Seq) when an index is rebuilt in place, so it
	// keeps its position among the table's keys.
	Seq int64
}

func (s *CreateIndexStmt) nodeType() string { return "CreateIndexStmt" }
func (s *CreateIndexStmt) statementNode()   {}

// CreateVectorIndexStmt represents a CREATE VECTOR INDEX statement for HNSW indexes
type CreateVectorIndexStmt struct {
	IfNotExists bool
	Index       string
	Table       string
	Column      string
}

func (s *CreateVectorIndexStmt) nodeType() string { return "CreateVectorIndexStmt" }
func (s *CreateVectorIndexStmt) statementNode()   {}

// DropIndexStmt represents a DROP INDEX statement
type DropIndexStmt struct {
	IfExists bool
	Index    string
	Table    string // MySQL DROP INDEX name ON table
}

func (s *DropIndexStmt) nodeType() string { return "DropIndexStmt" }
func (s *DropIndexStmt) statementNode()   {}

// CreateCollectionStmt represents a CREATE COLLECTION statement
type CreateCollectionStmt struct {
	IfNotExists bool
	Name        string
}

func (s *CreateCollectionStmt) nodeType() string { return "CreateCollectionStmt" }
func (s *CreateCollectionStmt) statementNode()   {}

// DropCollectionStmt represents a DROP COLLECTION statement
type DropCollectionStmt struct {
	IfExists bool
	Name     string
}

func (s *DropCollectionStmt) nodeType() string { return "DropCollectionStmt" }
func (s *DropCollectionStmt) statementNode()   {}

// CreateViewStmt represents a CREATE VIEW statement
type CreateViewStmt struct {
	IfNotExists bool
	OrReplace   bool
	Temporary   bool
	Name        string
	Columns     []string
	Query       *SelectStmt
	RawSQL      string
	// Alter marks ALTER VIEW: it replaces the definition of a view that
	// must exist (MySQL's 1146 otherwise).
	Alter bool
}

func (s *CreateViewStmt) nodeType() string { return "CreateViewStmt" }
func (s *CreateViewStmt) statementNode()   {}

// DropViewStmt represents a DROP VIEW statement
type DropViewStmt struct {
	IfExists bool
	Name     string
	// More holds further views of DROP VIEW v1, v2, ...
	More []string
}

func (s *DropViewStmt) nodeType() string { return "DropViewStmt" }
func (s *DropViewStmt) statementNode()   {}

// CreateTriggerStmt represents a CREATE TRIGGER statement
type CreateTriggerStmt struct {
	IfNotExists bool
	Name        string
	Table       string
	Time        string     // BEFORE, AFTER
	Event       string     // INSERT, UPDATE, DELETE
	Condition   Expression // WHEN condition (optional)
	Body        []Statement
	RawSQL      string
	// SQLMode is the session's sql_mode when the trigger was created,
	// under which its body runs (MySQL stores it with the trigger); nil
	// for definitions created without a session or before it was kept.
	SQLMode *string
	// Order is FOLLOWS or PRECEDES (MySQL's trigger order clause) and
	// OrderTrigger the trigger named there; empty without one.
	Order        string
	OrderTrigger string
}

func (s *CreateTriggerStmt) nodeType() string { return "CreateTriggerStmt" }
func (s *CreateTriggerStmt) statementNode()   {}

// DropTriggerStmt represents a DROP TRIGGER statement
type DropTriggerStmt struct {
	IfExists bool
	Name     string
}

func (s *DropTriggerStmt) nodeType() string { return "DropTriggerStmt" }
func (s *DropTriggerStmt) statementNode()   {}

// CreateProcedureStmt represents a CREATE PROCEDURE statement
type CreateProcedureStmt struct {
	IfNotExists bool
	Name        string
	Params      []*ParamDef
	Body        []Statement
	RawSQL      string
	// IsFunction marks CREATE FUNCTION: a stored function returning
	// Return (its RETURN expression, the parameters read as columns),
	// fitted to ReturnType (the declared type's text).
	IsFunction bool
	ReturnType string
	Return     Expression
	// ParamText and BodyText are the parameter list (inside its
	// parentheses) and the body as written, for SHOW CREATE's MySQL form;
	// empty when the parser had no input text.
	ParamText string
	BodyText  string
	// SQLMode is the session's sql_mode when the routine was created,
	// under which its body runs (MySQL stores it with the routine); nil
	// for definitions created without a session or before it was kept.
	SQLMode *string
}

func (s *CreateProcedureStmt) nodeType() string { return "CreateProcedureStmt" }
func (s *CreateProcedureStmt) statementNode()   {}

// DropProcedureStmt represents a DROP PROCEDURE statement
// AlterRoutineStmt is ALTER PROCEDURE|FUNCTION name characteristic...
// (COMMENT, LANGUAGE SQL, SQL SECURITY, {CONTAINS | NO | READS | MODIFIES}
// SQL ...). Routines run with the caller's privileges; the
// characteristics (Characteristics, their text as written) replace the
// routine's for SHOW CREATE and information_schema.
type AlterRoutineStmt struct {
	Name            string
	IsFunction      bool
	Characteristics string
}

func (s *AlterRoutineStmt) nodeType() string { return "AlterRoutineStmt" }
func (s *AlterRoutineStmt) statementNode()   {}

type DropProcedureStmt struct {
	IfExists   bool
	Name       string
	IsFunction bool // DROP FUNCTION
}

func (s *DropProcedureStmt) nodeType() string { return "DropProcedureStmt" }
func (s *DropProcedureStmt) statementNode()   {}

// CreatePolicyStmt represents a CREATE POLICY statement for row-level security
type CreatePolicyStmt struct {
	Name       string     // Policy name
	Table      string     // Table name
	Permissive bool       // true = PERMISSIVE (default), false = RESTRICTIVE
	Event      string     // ALL, SELECT, INSERT, UPDATE, DELETE
	Using      Expression // USING expression (for SELECT/UPDATE/DELETE)
	WithCheck  Expression // WITH CHECK expression (for INSERT/UPDATE)
	ForRoles   []string   // Roles this policy applies to (empty = all)
}

func (s *CreatePolicyStmt) nodeType() string { return "CreatePolicyStmt" }
func (s *CreatePolicyStmt) statementNode()   {}

// DropPolicyStmt represents a DROP POLICY statement
type DropPolicyStmt struct {
	IfExists bool
	Name     string
	Table    string
}

func (s *DropPolicyStmt) nodeType() string { return "DropPolicyStmt" }
func (s *DropPolicyStmt) statementNode()   {}

// ParamDef represents a procedure parameter
type ParamDef struct {
	Name string
	Type TokenType
	Mode TokenType // TokenIn (default), TokenOut, or TokenInout
	// TypeText is the declared type as written (VARCHAR(10), INT UNSIGNED).
	TypeText string
}

// CallProcedureStmt represents a CALL statement
type CallProcedureStmt struct {
	Name   string
	Params []Expression
	Args   []CallArg
}

func (s *CallProcedureStmt) nodeType() string { return "CallProcedureStmt" }
func (s *CallProcedureStmt) statementNode()   {}

// CallArg represents one CALL argument. Name is empty for positional arguments.
type CallArg struct {
	Name string
	Expr Expression
	// Var names the user variable (@v) given for the argument, which an
	// OUT or INOUT parameter writes back.
	Var string
}

// BeginStmt represents a BEGIN TRANSACTION statement
type BeginStmt struct {
	ReadOnly bool
	// ReadWrite: START TRANSACTION READ WRITE, which overrides a read-only
	// session's mode for the transaction.
	ReadWrite bool
	// ConsistentSnapshot: START TRANSACTION WITH CONSISTENT SNAPSHOT; the
	// transaction's SELECTs read the database as of its start.
	ConsistentSnapshot bool
}

func (s *BeginStmt) nodeType() string { return "BeginStmt" }
func (s *BeginStmt) statementNode()   {}

// CommitStmt represents a COMMIT statement
type CommitStmt struct {
	// Chain: COMMIT AND CHAIN begins a new transaction with the same
	// access mode; Release: COMMIT RELEASE ends the session afterwards.
	Chain, Release bool
}

func (s *CommitStmt) nodeType() string { return "CommitStmt" }
func (s *CommitStmt) statementNode()   {}

// RollbackStmt represents a ROLLBACK statement
type RollbackStmt struct {
	ToSavepoint string // Non-empty for ROLLBACK TO SAVEPOINT name
	// Chain and Release as on CommitStmt.
	Chain, Release bool
}

func (s *RollbackStmt) nodeType() string { return "RollbackStmt" }
func (s *RollbackStmt) statementNode()   {}

// SavepointStmt represents a SAVEPOINT name statement
type SavepointStmt struct {
	Name string
}

func (s *SavepointStmt) nodeType() string { return "SavepointStmt" }
func (s *SavepointStmt) statementNode()   {}

// ReleaseSavepointStmt represents a RELEASE SAVEPOINT name statement
type ReleaseSavepointStmt struct {
	Name string
}

func (s *ReleaseSavepointStmt) nodeType() string { return "ReleaseSavepointStmt" }
func (s *ReleaseSavepointStmt) statementNode()   {}

// ColumnDef represents a column definition in CREATE TABLE
type ColumnDef struct {
	Name string
	Type TokenType
	// Invisible is MySQL's INVISIBLE column: left out of SELECT * and of
	// an INSERT without a column list. Hidden columns (functional index
	// parts) are invisible and not shown by any metadata.
	Invisible bool
	Hidden    bool
	SQLType   string // the type as declared, e.g. DATETIME(6), VARCHAR(255), INT UNSIGNED
	// SRID is a spatial column's SRID attribute (POINT SRID 4326), nil
	// when not declared.
	SRID    *uint32
	NotNull bool
	// ExplicitNull: the column was declared NULL (MySQL refuses that on
	// a primary key column, 1171).
	ExplicitNull  bool
	Unique        bool
	UniqueName    string
	PrimaryKey    bool
	AutoIncrement bool
	Default       Expression
	// DefaultParenthesized: the DEFAULT was written as an expression in
	// parentheses (MySQL 8's DEFAULT (expr)), not as a literal.
	DefaultParenthesized bool
	OnUpdate             Expression // ON UPDATE <expr> (MySQL ON UPDATE CURRENT_TIMESTAMP)
	Check                Expression // CHECK (expression)
	CheckName            string     // Optional CHECK constraint name
	// UnenforcedCheck is a CHECK (...) NOT ENFORCED of the column, which
	// CREATE TABLE keeps as a table-level check that is not checked.
	UnenforcedCheck *CheckConstraintDef
	// ExtraChecks are the column's CHECKs after its first (MySQL keeps
	// each as a table check; the second replaced the first).
	ExtraChecks []CheckConstraintDef
	// CheckSeq is the position of the column's own CHECK among the checks
	// CREATE TABLE declares (1-based; 0: none): unnamed checks are named
	// t_chk_N in that order.
	CheckSeq   int
	Collation  string         // Optional COLLATE name
	Comment    string         // COMMENT 'text'
	Dimensions int            // For VECTOR type: number of dimensions
	ForeignKey *ForeignKeyDef // inline column-level REFERENCES constraint
	// Generated is the expression of a generated column,
	// [GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED]; both kinds are
	// stored.
	Generated Expression
	// GeneratedStored is set for AS (expr) STORED (or PERSISTENT); MySQL's
	// default is VIRTUAL. Every generated column is stored by the engine,
	// so this only decides what SHOW CREATE TABLE prints.
	GeneratedStored bool
}

// ForeignKeyDef represents a foreign key constraint
type ForeignKeyDef struct {
	Name string
	// IndexName is FOREIGN KEY index_name (...): the name of the index
	// generated for a key without a CONSTRAINT name.
	IndexName         string
	Columns           []string
	ReferencedTable   string
	ReferencedColumns []string
	OnDelete          string
	OnUpdate          string
}

// IndexHintClause is one MySQL index hint: Kind USE, FORCE or IGNORE,
// For "", JOIN, ORDER BY or GROUP BY, and the index names (PRIMARY for
// the primary key; none for USE INDEX ()).
type IndexHintClause struct {
	Kind  string
	For   string
	Names []string
}

// TableRef represents a table reference
type TableRef struct {
	Name         string
	Alias        string
	Subquery     *SelectStmt // non-nil for derived tables: FROM (SELECT ...) AS alias
	SubqueryStmt Statement   // non-nil for derived tables with UNION: FROM (SELECT ... UNION ...) AS alias
	IndexHint    string      // hint for index usage (e.g., "auto", "primary", "idx_name")
	NotIndexed   bool        // SQLite-style NOT INDEXED table hint
	// IndexHints are MySQL's {USE | FORCE | IGNORE} INDEX hints, in
	// statement order. The planner chooses indexes itself; they decide
	// only whether the order MySQL reads the rows in follows an index.
	IndexHints []IndexHintClause
	// JoinGroup is a parenthesized join used as one table,
	// JOIN (a JOIN b ON ...) ON ...: its From and Joins (Columns is *).
	// Name holds a generated name; the catalog runs the group as a derived
	// table whose columns keep their table aliases (expandJoinGroups).
	JoinGroup *SelectStmt
	// JSONTable is JSON_TABLE(...) AS alias; Name holds a generated name.
	JSONTable *JSONTable
	// Lateral marks LATERAL (SELECT ...) alias: the subquery may read
	// columns of the tables before it in FROM.
	Lateral bool
	// Partitions is MySQL's partition selection, t PARTITION (p1, p2):
	// only those partitions' rows are read (the engine adds the condition,
	// pkg/engine/partition_selection.go).
	Partitions []string
}

// JoinClause represents a JOIN clause
type JoinClause struct {
	Type      TokenType // TokenInner, TokenLeft, TokenRight, TokenOuter, TokenCross
	Table     *TableRef
	Condition Expression
	Using     []string // Column names for USING clause (alternative to ON)
	Natural   bool     // NATURAL JOIN - match columns with same name automatically
	// Comma marks a CROSS join written as a comma (FROM a, b), which binds
	// less tightly than JOIN keywords: FROM a, b RIGHT JOIN c is
	// a CROSS JOIN (b RIGHT JOIN c).
	Comma bool
}

// OrderByExpr represents an ORDER BY expression
type OrderByExpr struct {
	Expr Expression
	Desc bool
	// NullsFirst is honored only when NullsSpecified is true; otherwise NULL
	// placement defaults to last for ASC and first for DESC.
	NullsFirst     bool
	NullsSpecified bool
}

// Identifier represents an identifier expression
// DefaultExpr is the `DEFAULT` keyword used as a value in INSERT ... VALUES.
// The insert path resolves it to the column's defined default.
type DefaultExpr struct{}

func (e *DefaultExpr) nodeType() string { return "DefaultExpr" }
func (e *DefaultExpr) expressionNode()  {}
func (e *DefaultExpr) Evaluate(Evaluator) (interface{}, error) {
	// Resolved by the insert path; evaluating elsewhere yields NULL.
	return nil, nil
}

// AcceptVisitor treats DEFAULT as NULL for any visitor; the insert path resolves
// it to the column default before evaluation, so visitors never see it in
// practice.
func (e *DefaultExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return v.VisitNullLiteral(&NullLiteral{}, ctx)
}

type Identifier struct {
	Name string
}

func (e *Identifier) nodeType() string { return "Identifier" }
func (e *Identifier) expressionNode()  {}
func (e *Identifier) Evaluate(ev Evaluator) (interface{}, error) {
	// @@session.name is a system variable, not table.column.
	if dotIdx := strings.IndexByte(e.Name, '.'); dotIdx > 0 && dotIdx < len(e.Name)-1 && e.Name[0] != '@' {
		return ev.EvalQualifiedIdentifier(e.Name[:dotIdx], e.Name[dotIdx+1:])
	}
	return ev.EvalIdentifier(e.Name)
}

// QualifiedIdentifier represents a qualified identifier (table.column)
type QualifiedIdentifier struct {
	Table  string
	Column string
}

func (e *QualifiedIdentifier) nodeType() string { return "QualifiedIdentifier" }
func (e *QualifiedIdentifier) expressionNode()  {}
func (e *QualifiedIdentifier) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalQualifiedIdentifier(e.Table, e.Column)
}

// ColumnRef represents a column reference (can be used for RETURNING *)
type ColumnRef struct {
	Table  string // Optional table name
	Column string // Column name or "*"
}

func (e *ColumnRef) nodeType() string { return "ColumnRef" }
func (e *ColumnRef) expressionNode()  {}
func (e *ColumnRef) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalColumnRef(e.Table, e.Column)
}

// StringLiteral represents a string literal
type StringLiteral struct {
	Value string
	// Hex: written as a hexadecimal or bit-value literal (0x41, x'41',
	// b'1'). It is a binary string, but arithmetic, comparisons with
	// numbers and numeric columns read it as an unsigned number
	// (HexNumber), as MySQL does.
	Hex bool
	// Bit: written as a bit-value literal (b'1'), signed in arithmetic.
	Bit bool
	// Introducer is the character set introducer written before the
	// string (_utf8mb4), "" without one: MySQL's view text keeps it.
	Introducer string
	// Session is the session function (DATABASE, CONNECTION_ID, ...)
	// whose value the parser substituted (ParseOptions.Variables), ""
	// otherwise: the result keeps the function's type.
	Session string
	// Source is the aggregate whose value this literal is in a grouped
	// row (nil otherwise): MAX(time_col) keeps the column's type, so
	// CAST(MAX(tm) AS DATETIME) is today plus the time.
	Source *FunctionCall
	// SysVar: as NumberLiteral.SysVar.
	SysVar string
	// UserVar: as NumberLiteral.UserVar.
	UserVar string
}

// HexNumber is the unsigned big-endian number of a hex literal's bytes:
// an int64 when it fits, else a float64.
func (e *StringLiteral) HexNumber() interface{} {
	var u uint64
	b := []byte(e.Value)
	if len(b) > 8 {
		f := 0.0
		for _, c := range b {
			f = f*256 + float64(c)
		}
		return f
	}
	for _, c := range b {
		u = u<<8 | uint64(c)
	}
	if u > math.MaxInt64 {
		return float64(u)
	}
	return int64(u)
}

// IsHexLiteral reports whether e is a hexadecimal or bit-value literal.
func IsHexLiteral(e Expression) (*StringLiteral, bool) {
	s, ok := e.(*StringLiteral)
	return s, ok && s.Hex
}

// NumericHexOperands converts a hex-literal operand of op to its number
// where MySQL reads it as one: always for arithmetic and bit operators,
// and for comparisons when the other operand is a number.
func NumericHexOperands(op TokenType, le, re Expression, left, right interface{}) (interface{}, interface{}) {
	lh, lok := IsHexLiteral(le)
	rh, rok := IsHexLiteral(re)
	if !lok && !rok {
		return left, right
	}
	numeric := func(v interface{}) bool {
		switch v.(type) {
		case int64, float64, int, bool:
			return true
		}
		return false
	}
	switch op {
	case TokenPlus, TokenMinus, TokenStar, TokenSlash, TokenPercent,
		TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight,
		TokenAnd, TokenOr: // a condition reads a hex literal as its number
		if lok {
			left = lh.HexNumber()
		}
		if rok {
			right = rh.HexNumber()
		}
	case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
		if lok && numeric(right) {
			left = lh.HexNumber()
		}
		if rok && numeric(left) {
			right = rh.HexNumber()
		}
	}
	return left, right
}

func (e *StringLiteral) nodeType() string                        { return "StringLiteral" }
func (e *StringLiteral) expressionNode()                         {}
func (e *StringLiteral) Evaluate(Evaluator) (interface{}, error) { return e.Value, nil }

// NumberLiteral represents a numeric literal
type NumberLiteral struct {
	Value float64
	Raw   string
	// Source is the aggregate call whose result this literal holds (an
	// aggregate substituted into its select expression), so DecimalText
	// gives MAX(price) its column's scale.
	Source *FunctionCall
	// Session is the session function (DATABASE, CONNECTION_ID, ...)
	// whose value the parser substituted (ParseOptions.Variables), ""
	// otherwise: the result keeps the function's type.
	Session string
	// SysVar is the system variable (@@autocommit) whose session value
	// the parser substituted: the result column keeps the variable's type.
	SysVar string
	// UserVar is the user variable (@v) whose value the parser
	// substituted: the result column is typed as MySQL types user
	// variables (nullable, BIGINT of length 21).
	UserVar string
}

func (e *NumberLiteral) nodeType() string { return "NumberLiteral" }
func (e *NumberLiteral) expressionNode()  {}
func (e *NumberLiteral) Evaluate(Evaluator) (interface{}, error) {
	// Preserve full int64 precision for integer literals; float64 can only hold
	// integers exactly up to 2^53, so large INTEGER values would otherwise be
	// silently corrupted.
	if e.Raw != "" && !strings.ContainsAny(e.Raw, ".eE") {
		if i, err := strconv.ParseInt(e.Raw, 10, 64); err == nil {
			return i, nil
		}
		// 2^63 .. 2^64-1 is a BIGINT UNSIGNED in MySQL.
		if u, err := strconv.ParseUint(e.Raw, 10, 64); err == nil {
			return u, nil
		}
	}
	// A decimal literal with more digits than float64 holds stays exact
	// (decimal_value.go).
	if e.Raw != "" && !strings.ContainsAny(e.Raw, "eExX") {
		if d, ok := ParseExactDecimal(e.Raw); ok {
			return d, nil
		}
	}
	return e.Value, nil
}

// BooleanLiteral represents a boolean literal
type BooleanLiteral struct {
	Value bool
}

func (e *BooleanLiteral) nodeType() string                        { return "BooleanLiteral" }
func (e *BooleanLiteral) expressionNode()                         {}
func (e *BooleanLiteral) Evaluate(Evaluator) (interface{}, error) { return e.Value, nil }

// IntervalValue is the evaluated result of an INTERVAL expression: an integer
// magnitude and an uppercase time unit (e.g. {5, "DAY"}). Date arithmetic —
// DATE_ADD/DATE_SUB and the +/- operators — interprets it against a date/time.
type IntervalValue struct {
	N    int64
	Unit string
	// Months and Micros hold a compound unit's value (YEAR_MONTH,
	// DAY_SECOND, ...; IsCompoundIntervalUnit); N is unused then.
	Months, Micros int64
	// FracSecond marks a fractional SECOND amount held as MICROSECONDs:
	// unlike a MICROSECOND interval it keeps a DATETIME(3) value at
	// three fractional digits.
	FracSecond bool
	// Scale is the fractional digits the interval gives a date-time
	// result when ScaleKnown (MySQL's interval decimals: 6 for
	// MICROSECOND units, the amount's decimals for SECOND, else 0), and
	// Typed reports that the date operand is a DATE/DATETIME/TIMESTAMP
	// value rather than a string (intervalResultScale).
	Scale      int
	ScaleKnown bool
	Typed      bool
	// TypeKnown reports that Typed was worked out from the operand's
	// expression (markTypedInterval): a time-shaped string that is not
	// TIME-typed is then read as a date-time ('10:00:00' + INTERVAL 1
	// HOUR is NULL, as in MySQL).
	TypeKnown bool
}

// daysInterval is the INTERVAL n DAY that ADDDATE(d, n) and SUBDATE(d, n)
// stand for, read as IntervalExpr reads its amount; ok is false for a
// value that is no number.
func daysInterval(e Expression, v interface{}) (IntervalValue, bool) {
	if f, isFloat := v.(float64); isFloat {
		v = math.Round(f)
	}
	n, ok := intervalMagnitude(v)
	if !ok {
		return IntervalValue{}, false
	}
	scale, known := intervalScale(e, "DAY")
	return IntervalValue{N: n, Unit: "DAY", Scale: scale, ScaleKnown: known}, true
}

// intervalScale is MySQL's decimals of an interval of unit whose amount
// is e (Item_date_add_interval::resolve_type); ok is false when the
// amount's decimals are not known from its syntax.
func intervalScale(e Expression, unit string) (int, bool) {
	switch {
	case unit == "MICROSECOND" || strings.HasSuffix(unit, "_MICROSECOND"):
		return 6, true
	case unit != "SECOND":
		return 0, true
	}
	switch x := e.(type) {
	case *UnaryExpr:
		return intervalScale(x.Expr, unit)
	case *StringLiteral:
		if x.Hex {
			return 0, false
		}
		return 6, true // a string's decimals are not fixed
	case *NumberLiteral:
		if strings.ContainsAny(x.Raw, "eExX") {
			if strings.ContainsAny(x.Raw, "xX") {
				return 0, true
			}
			return 6, true // a DOUBLE literal
		}
		if i := strings.IndexByte(x.Raw, '.'); i >= 0 {
			return min(len(x.Raw)-i-1, 6), true
		}
		return 0, true
	}
	return 0, false
}

// typedTemporalOperand reports a date operand of interval arithmetic that
// is a DATE/DATETIME/TIMESTAMP value (a column, CAST, temporal function)
// rather than a string, whose result MySQL types with fixed decimals.
func typedTemporalOperand(e Expression, v interface{}, ev Evaluator) bool {
	switch x := e.(type) {
	case *StringLiteral:
		if x.Source == nil {
			return false // MAX(tm) substituted into a grouped row is typed
		}
	case *PlaceholderExpr, *NullLiteral:
		return false
	}
	te, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return false
	}
	switch te.TemporalType(e, v) {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		// A TIME operand becomes a DATETIME of its digits:
		// SEC_TO_TIME('100') + INTERVAL 1 DAY keeps six.
		return true
	}
	return false
}

// markTypedInterval sets Typed on an interval value applied to the date
// operand e (value v).
func markTypedInterval(iv interface{}, e Expression, v interface{}, ev Evaluator) interface{} {
	if x, ok := iv.(IntervalValue); ok {
		x.Typed = typedTemporalOperand(e, v, ev)
		x.TypeKnown = true
		return x
	}
	return iv
}

// IntervalExpr is the SQL `INTERVAL <value> <unit>` construct, e.g.
// `INTERVAL 5 DAY` / `INTERVAL n MONTH`, used in DATE_ADD/DATE_SUB and in
// `date + INTERVAL ...` arithmetic.
type IntervalExpr struct {
	Value Expression
	Unit  string
}

func (e *IntervalExpr) nodeType() string { return "IntervalExpr" }
func (e *IntervalExpr) expressionNode()  {}

// AcceptVisitor returns the interval so Walk can descend into its magnitude.
func (e *IntervalExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} {
	return e
}

func (e *IntervalExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if e.Value == nil {
		return nil, nil
	}
	v, err := e.Value.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	if ee, ok := ev.(EnumEvaluator); ok {
		// INTERVAL e DAY of an ENUM column adds its position.
		if n, ok := ee.EnumOrdinal(e.Value, v); ok {
			v = n
		}
	}
	unit := strings.ToUpper(e.Unit)
	if h, hex := IsHexLiteral(e.Value); hex && !IsCompoundIntervalUnit(unit) {
		v = h.HexNumber() // INTERVAL 0x02 DAY is two days
	}
	if IsCompoundIntervalUnit(unit) {
		months, micros, ok := compoundInterval(v, unit)
		if !ok {
			return nil, nil // MySQL: NULL (with a warning) for a malformed value
		}
		scale, known := intervalScale(e.Value, unit)
		return IntervalValue{Unit: unit, Months: months, Micros: micros, Scale: scale, ScaleKnown: known}, nil
	}
	scale, known := intervalScale(e.Value, unit)
	if unit == "SECOND" {
		text, isText := v.(string)
		if st, ok := v.(fmt.Stringer); ok && !isText {
			if _, typed := v.(Decimal); !typed {
				text, isText = st.String(), true
			}
		}
		if _, err := strconv.ParseFloat(strings.TrimSpace(text), 64); isText && err != nil {
			if cn, ok := ev.(ConversionNoter); ok { // SECOND reads a DECIMAL
				cn.NoteConversion(fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", text)) //nolint:staticcheck // MySQL's message (1292)
			}
		}
		// INTERVAL 1.5 SECOND keeps its fraction (MySQL adds 1.5 s).
		if micros, ok := fractionalSeconds(v); ok {
			return IntervalValue{N: micros, Unit: "MICROSECOND", FracSecond: true, Scale: scale, ScaleKnown: known}, nil
		}
	}
	if f, isFloat := v.(float64); isFloat && unit != "SECOND" {
		// An amount read as an integer past BIGINT: INTERVAL POW(10, 20)
		// DAY is 1690, as its val_int, and INTERVAL 1e20 DAY BIGINT's
		// largest value (SECOND reads a DECIMAL).
		repl, err := doubleBigintOverflow(ev, e.Value, f)
		if err != nil {
			return nil, err
		}
		switch r := math.Round(f); {
		case repl != nil:
			v = repl
		case r >= 1<<63:
			v = int64(math.MaxInt64)
		case r < -(1 << 63):
			v = int64(math.MinInt64)
		}
	}
	if f, isFloat := v.(float64); isFloat {
		// A fractional number of other units rounds half away from
		// zero, as in MySQL (INTERVAL 1.5 DAY is 2 days), a DOUBLE half
		// to even, as its val_int does (INTERVAL 2.5e0 DAY is 2 days); a
		// string is read up to its fraction ('2.7' DAY is 2 days).
		if approximateExpr(e.Value, ev, 0) {
			v = math.RoundToEven(f)
		} else {
			v = math.Round(f)
		}
	}
	if st, ok := v.(fmt.Stringer); ok {
		if _, typed := v.(Decimal); !typed {
			v = st.String()
		}
	}
	if text, ok := v.(string); ok && unit != "SECOND" {
		noteIntegerTruncation(ev, text) // INTERVAL '2x' DAY warns, as val_int does
	}
	n, ok := intervalMagnitude(v)
	if !ok {
		return nil, fmt.Errorf("INTERVAL value must be numeric, got %T", v)
	}
	return IntervalValue{N: n, Unit: unit, Scale: scale, ScaleKnown: known}, nil
}

// fractionalSeconds is v as microseconds when it is a number or numeric
// string with a fraction.
func fractionalSeconds(v interface{}) (int64, bool) {
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case string:
		t := strings.TrimSpace(x)
		if !strings.Contains(t, ".") {
			return 0, false
		}
		var ok bool
		if f, ok = leadingNumber(t); !ok { // '1.5x' SECOND is 1.5 s, warned
			return 0, false
		}
	default:
		return 0, false
	}
	if f == math.Trunc(f) || math.IsInf(f, 0) || math.IsNaN(f) || math.Abs(f) > 1e12 {
		return 0, false
	}
	return int64(math.Round(f * 1e6)), true
}

// intervalMagnitude coerces an evaluated INTERVAL value to an int64 count.
func intervalMagnitude(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case float64:
		return int64(n), true
	case float32:
		return int64(n), true
	case bool:
		if n {
			return 1, true
		}
		return 0, true
	case Decimal:
		f, _ := n.Rat().Float64()
		return int64(math.Round(f)), true
	case string:
		return leadingInterval(n), true
	case fmt.Stringer: // column text
		return leadingInterval(n.String()), true
	}
	return 0, false
}

// leadingInterval reads a string INTERVAL amount as MySQL does: its
// leading integer ('3x' is 3, '2.7' is 2, 'abc' and an empty string are 0).
func leadingInterval(s string) int64 {
	s = strings.TrimSpace(s)
	end := 0
	if end < len(s) && (s[end] == '-' || s[end] == '+') {
		end++
	}
	digits := end
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == digits {
		return 0
	}
	i, err := strconv.ParseInt(s[:end], 10, 64)
	if err != nil {
		return 0
	}
	return i
}

// NullLiteral represents NULL
type NullLiteral struct {
	// Session is the session function (DATABASE, CONNECTION_ID, ...)
	// whose value the parser substituted (ParseOptions.Variables), ""
	// otherwise: the result keeps the function's type.
	Session string
}

func (e *NullLiteral) nodeType() string                        { return "NullLiteral" }
func (e *NullLiteral) expressionNode()                         {}
func (e *NullLiteral) Evaluate(Evaluator) (interface{}, error) { return nil, nil }

// VectorLiteral represents a vector literal [0.1, 0.2, 0.3, ...]
type VectorLiteral struct {
	Values []float64
}

func (e *VectorLiteral) nodeType() string                        { return "VectorLiteral" }
func (e *VectorLiteral) expressionNode()                         {}
func (e *VectorLiteral) Evaluate(Evaluator) (interface{}, error) { return e.Values, nil }

// BinaryExpr represents a binary expression
type BinaryExpr struct {
	Left     Expression
	Operator TokenType
	Right    Expression
}

func (e *BinaryExpr) nodeType() string { return "BinaryExpr" }
func (e *BinaryExpr) expressionNode()  {}
func (e *BinaryExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if be, changed, err := e.withHexBranches(ev); err != nil || changed {
		if err != nil {
			return nil, err
		}
		return be.Evaluate(ev)
	}
	if (e.Operator == TokenPlus || e.Operator == TokenMinus) && isIntervalExpr(e.Right) {
		// A NULLIF date operand is read as its integer, as DATE_ADD reads
		// it: NULLIF('2024-02-29', 'x') + INTERVAL 1 DAY is NULL (2024).
		if n, ok, err := nullifIntegerBranch(ev, e.Left); err != nil {
			return nil, err
		} else if ok {
			cp := *e
			cp.Left = n
			return cp.Evaluate(ev)
		}
	}
	left, err := e.Left.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if e.Operator == TokenAnd || e.Operator == TokenOr {
		if v, done := e.shortCircuit(ev, left); done {
			return v, nil
		}
	}
	if left == nil && (e.Operator != TokenNullSafeEq && isCollatedComparison(e.Operator) || isBitOperator(e.Operator) ||
		(e.Operator == TokenPlus || e.Operator == TokenMinus) && isIntervalExpr(e.Right)) {
		// MySQL's comparators, bit operators and date + INTERVAL read the
		// right operand only when the left is not NULL: d = DATE('x') over
		// a NULL d raises no warning, nor a strict data change's error.
		return nil, nil
	}
	// The right operand of AND/OR, read only when the left one does not
	// decide, takes a hex literal an IF/CASE chooses as its number too
	// (NULL OR IF(0, 'x', 0x41) is 1), as withHexBranches does elsewhere.
	rightExpr := e.Right
	if e.Operator == TokenAnd || e.Operator == TokenOr {
		x, changed, err := hexBranchOperand(ev, e.Right)
		if err != nil {
			return nil, err
		}
		if changed {
			rightExpr = x
		}
	}
	right, err := rightExpr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if isBitOperator(e.Operator) {
		if v, ok, err := binaryStringBitOp(ev, e, left, right); ok || err != nil {
			return v, err
		}
	}
	if isCollatedComparison(e.Operator) {
		if v, ok := jsonComparison(ev, e.Operator, e.Left, rightExpr, left, right); ok {
			return v, nil
		}
		if err := binaryLiteralConversionError(ev, e.Left, rightExpr, left, right); err != nil {
			return nil, err
		}
	}
	if e.Operator == TokenAnd || e.Operator == TokenOr {
		if t, ok := jsonLogicalOperand(ev, e.Left, left); ok {
			left = t
		}
		if t, ok := jsonLogicalOperand(ev, rightExpr, right); ok {
			right = t
		}
	}
	switch {
	case isArithmeticOperator(e.Operator) && !intervalOperand(left, right):
		// A TEXT/BLOB column reads as a number quietly (lob_numbers.go);
		// body + INTERVAL 1 DAY is date arithmetic.
		left, right = jsonColumnNumber(ev, e.Left, left, "DOUBLE"), jsonColumnNumber(ev, rightExpr, right, "DOUBLE")
		left, right = lobNumber(ev, e.Left, left), lobNumber(ev, rightExpr, right)
	case isCollatedComparison(e.Operator) && isNumberValue(right):
		left = lobNumber(ev, e.Left, left)
	case isCollatedComparison(e.Operator) && isNumberValue(left):
		right = lobNumber(ev, rightExpr, right)
	}
	left, right = NumericHexOperands(e.Operator, e.Left, rightExpr, left, right)
	if ee, ok := ev.(EnumEvaluator); ok {
		left, right = numericEnumOperands(ee, e.Operator, e.Left, rightExpr, left, right)
	}
	if isBitOperator(e.Operator) {
		if left, err = bitIntegerOperand(ev, e.Left, left); err != nil {
			return nil, err
		}
		if right, err = bitIntegerOperand(ev, rightExpr, right); err != nil {
			return nil, err
		}
	}
	left, right = bitApproximateOperands(ev, e, left, right)
	if te, ok := ev.(TemporalNumberEvaluator); ok && (isArithmeticOperator(e.Operator) || isBitOperator(e.Operator)) && !intervalOperand(left, right) {
		// A DATE/DATETIME/TIME column in arithmetic is its number
		// (d + 0 is 20240305101112), as in MySQL; d + INTERVAL n unit is
		// date arithmetic (a fractional number form was no date: NULL).
		if isTextValue(left) {
			if v, ok := te.TemporalNumber(e.Left, left); ok {
				left = v
			}
		}
		if isTextValue(right) {
			if v, ok := te.TemporalNumber(rightExpr, right); ok {
				right = v
			}
		}
	}
	if tc, ok := ev.(TemporalComparisonEvaluator); ok && isTemporalComparison(e.Operator) {
		left, right = temporalComparands(tc, e.Left, rightExpr, left, right)
		left, right = timeBesideDate(ev, e.Left, rightExpr, left, right)
	}
	if isCollatedComparison(e.Operator) && !NumberCompared(left) && !NumberCompared(right) {
		if f := comparisonFold(ev, e.Left, rightExpr); f != nil && !temporalCompared(ev, e.Left, left) && !temporalCompared(ev, rightExpr, right) {
			left, right = f.Fold(left), f.Fold(right)
		}
	}
	if v, ok, err := approximateArithmetic(ev, e, left, right); ok {
		if err != nil {
			err = namedRangeError(ev, e, err)
		}
		return v, err
	}
	if v, ok := decimalIntegerOverflow(ev, e, left, right); ok {
		return v, nil
	}
	if v, ok := decimalArithmeticExact(ev, e, left, right); ok {
		return v, nil
	}
	if e.Operator == TokenPlus || e.Operator == TokenMinus {
		left = timeForDateInterval(ev, e.Left, left, right)
		if e.Operator == TokenPlus {
			right = timeForDateInterval(ev, rightExpr, right, left) // INTERVAL 1 DAY + t
		}
		right = markTypedInterval(right, e.Left, left, ev)
		if e.Operator == TokenPlus {
			left = markTypedInterval(left, rightExpr, right, ev)
		}
	}
	if v, ok, err := unsignedTypedArithmetic(ev, e, left, right); ok {
		return v, err
	}
	if isTemporalComparison(e.Operator) {
		left, right = constantComparands(ev, e.Left, rightExpr, left, right)
		if r, ok := untypedDateTexts(ev, e, rightExpr, left, right); ok {
			return r, nil
		}
		if r, ok := untypedTimeTexts(ev, e, rightExpr, left, right); ok {
			return r, nil
		}
	}
	v, err := ev.EvalBinaryExpr(left, right, e.Operator)
	if err != nil {
		err = namedRangeError(ev, e, err)
	}
	if e.Operator == TokenSlash && err == nil {
		// A Decimal quotient too: a 16-decimal dividend divided by 7 keeps
		// do_div_mod's 27 digits, not its shown 20 rounded.
		switch v.(type) {
		case float64, Decimal:
			if q, ok := decimalQuotient(ev, e, left, right); ok {
				v = q
			}
		}
	}
	if n, isInt := v.(int64); isInt && n < 0 && err == nil {
		if uerr := unsignedResultError(ev, e, left, right); uerr != nil {
			return nil, uerr
		}
	}
	if n, isInt := v.(int64); isInt && err == nil && (isTextValue(left) || isTextValue(right)) {
		switch e.Operator {
		case TokenPlus, TokenMinus, TokenStar, TokenPercent:
			// A string in arithmetic is a DOUBLE in MySQL, so the
			// result is too: '1' + 1 is 2.0 in JSON and
			// 9223372036854775807 + 'abc' is 9.223372036854776e18.
			return float64(n), nil
		}
	}
	return v, err
}

// timeBesideDate reads a TIME operand compared with a DATE/DATETIME/
// TIMESTAMP one as the date-time it is on the statement's day, as MySQL
// compares them (DATE(d) < TIME(d) holds for a past d; the texts were
// compared).
func timeBesideDate(ev Evaluator, le, re Expression, left, right interface{}) (interface{}, interface{}) {
	if !isTextValue(left) || !isTextValue(right) {
		return left, right
	}
	te, ok := ev.(TemporalTypeEvaluator)
	td, ok2 := ev.(TimeAsDatetimeEvaluator)
	if !ok || !ok2 {
		return left, right
	}
	isDate := func(k string) bool { return k == "DATE" || k == "DATETIME" || k == "TIMESTAMP" }
	lk, rk := te.TemporalType(le, left), te.TemporalType(re, right)
	switch {
	case lk == "TIME" && isDate(rk):
		if dt, ok := td.TimeAsDatetime(left); ok {
			left = dt
		}
	case rk == "TIME" && isDate(lk):
		if dt, ok := td.TimeAsDatetime(right); ok {
			right = dt
		}
	}
	return left, right
}

// shortCircuit reports the result of AND/OR when the left operand decides
// it (FALSE AND x is FALSE, TRUE OR x is TRUE), as MySQL evaluates them:
// the right operand is not evaluated, so 0 AND EXP(2024) is 0 rather than
// an out-of-range error. The left value is read as the full evaluation
// reads it (JSON, hex and ENUM operands) by combining it with NULL.
func (e *BinaryExpr) shortCircuit(ev Evaluator, left interface{}) (interface{}, bool) {
	if left == nil {
		return nil, false
	}
	if t, ok := jsonLogicalOperand(ev, e.Left, left); ok {
		left = t
	}
	left, _ = NumericHexOperands(e.Operator, e.Left, e.Right, left, nil)
	if ee, ok := ev.(EnumEvaluator); ok {
		left, _ = numericEnumOperands(ee, e.Operator, e.Left, e.Right, left, nil)
	}
	v, err := ev.EvalBinaryExpr(left, nil, e.Operator)
	if err != nil || v == nil {
		return nil, false
	}
	truthy := evalConditionTruthy(ev, v)
	if (e.Operator == TokenAnd && !truthy) || (e.Operator == TokenOr && truthy) {
		return v, true
	}
	return nil, false
}

// randSite identifies a RAND call in the statement's AST.
func randSite(e *FunctionCall) int64 {
	return int64(reflect.ValueOf(e).Pointer())
}

// constantSeed reports a RAND seed that is the same on every row: a
// literal, placeholder or arithmetic over them.
func constantSeed(e Expression) bool {
	switch x := e.(type) {
	case *NumberLiteral, *StringLiteral, *PlaceholderExpr, *NullLiteral, *BooleanLiteral:
		return true
	case *UnaryExpr:
		return constantSeed(x.Expr)
	case *BinaryExpr:
		return constantSeed(x.Left) && constantSeed(x.Right)
	}
	return false
}

// TemporalNumberEvaluator converts the value of a DATE, DATETIME,
// TIMESTAMP or TIME column reference to the number MySQL uses in
// arithmetic (YYYYMMDD, YYYYMMDDhhmmss[.ffffff], hhmmss).
type TemporalNumberEvaluator interface {
	TemporalNumber(e Expression, v interface{}) (interface{}, bool)
}

// TemporalComparisonEvaluator reads a number compared with a DATE,
// DATETIME or TIMESTAMP column reference as MySQL does: as the date it
// names (d = 20240131), else the column as its number. ok is false when
// col is no such column or other is no number.
type TemporalComparisonEvaluator interface {
	TemporalComparand(col Expression, colVal, other interface{}) (newCol, newOther interface{}, ok bool)
}

// TemporalOperandEvaluator is TemporalComparand told whether the other
// operand is a constant, which MySQL converts to the column's type (a
// TIME(1) column = '10:00:00.47' compares with '10:00:00.5') while another
// column's value keeps its own digits.
type TemporalOperandEvaluator interface {
	TemporalComparandOf(col Expression, colVal, other interface{}, constant bool) (newCol, newOther interface{}, ok bool)
}

// TemporalBoundEvaluator is TemporalOperandEvaluator for a BETWEEN bound,
// which MySQL converts to the column's type even when a comparison
// operator compares the values as text (a TIME column BETWEEN '00:00:00'
// AND '2024-01-01' reads the bound as 00:20:24, while < '2024-01-01'
// compares text).
type TemporalBoundEvaluator interface {
	TemporalBoundOf(col Expression, colVal, other interface{}, constant bool) (newCol, newOther interface{}, ok bool)
}

// temporalBound is temporalComparand for a BETWEEN bound.
func temporalBound(tc TemporalComparisonEvaluator, col Expression, colVal, other interface{}, otherExpr Expression) (interface{}, interface{}, bool) {
	if be, ok := tc.(TemporalBoundEvaluator); ok {
		return be.TemporalBoundOf(col, colVal, other, otherExpr == nil || constantOperand(otherExpr))
	}
	return temporalComparand(tc, col, colVal, other, otherExpr)
}

// isTemporalExprShape reports an expression that may have a temporal
// type: a CAST, a function call or arithmetic (d + INTERVAL 1 DAY).
func isTemporalExprShape(e Expression) bool {
	switch e.(type) {
	case *CastExpr, *FunctionCall, *BinaryExpr, *SubqueryExpr:
		return true
	}
	return false
}

// untypedDateTexts compares two strings shaped like dates of different
// lengths ('2024-01-02' and '2024-01-02 00:00:00') when neither operand
// is a DATE/DATETIME/TIME: MySQL compares them as strings
// ('2024-01-02' = '2024-01-02 00:00:00' is false), while the evaluator's
// comparison reads a date as the midnight date-time for temporal
// columns.
func untypedDateTexts(ev Evaluator, e *BinaryExpr, rightExpr Expression, left, right interface{}) (interface{}, bool) {
	a, ok := textArgument(left)
	if !ok || !isTextValue(left) {
		return nil, false
	}
	b, ok := textArgument(right)
	if !ok || !isTextValue(right) || len(a) == len(b) || !dateShapedText(a) || !dateShapedText(b) {
		return nil, false
	}
	if temporalCompared(ev, e.Left, left) || temporalCompared(ev, rightExpr, right) {
		return nil, false
	}
	if st, ok := ev.(StaticTemporalEvaluator); ok && (st.StaticTemporalType(e.Left) != "" || st.StaticTemporalType(rightExpr) != "") {
		return nil, false
	}
	c := strings.Compare(a, b)
	switch e.Operator {
	case TokenEq, TokenNullSafeEq:
		return c == 0, true
	case TokenNeq:
		return c != 0, true
	case TokenLt:
		return c < 0, true
	case TokenGt:
		return c > 0, true
	case TokenLte:
		return c <= 0, true
	case TokenGte:
		return c >= 0, true
	}
	return nil, false
}

// untypedDateList is untypedDateTexts for x IN (list): a date-shaped
// text compared with items of other lengths, none of them DATE/DATETIME
// typed, is a string comparison ('2024-01-02 00:00:00' IN ('2024-01-02')
// is false over a character column). It applies when every item that is
// not NULL compares so and reads nothing that may change (literals,
// NULL, placeholders and column references), since the items are read again
// when it does not.
func untypedDateList(ev Evaluator, e *InExpr, val interface{}) (interface{}, bool, error) {
	if e.Subquery != nil || len(e.List) == 0 || len(e.List) > 32 || !isTextValue(val) {
		return nil, false, nil
	}
	if s, ok := textArgument(val); !ok || !dateShapedText(s) || temporalTypedOperand(ev, e.Expr, val) {
		return nil, false, nil
	}
	for _, item := range e.List {
		switch item.(type) {
		case *StringLiteral, *NullLiteral, *PlaceholderExpr, *Identifier, *QualifiedIdentifier:
		default:
			return nil, false, nil
		}
	}
	found, sawNull := false, false
	for _, item := range e.List {
		iv, err := item.Evaluate(ev)
		if err != nil {
			return nil, false, err
		}
		if iv == nil {
			sawNull = true
			continue
		}
		r, ok := untypedDateTexts(ev, &BinaryExpr{Left: e.Expr, Operator: TokenEq, Right: item}, item, val, iv)
		if !ok {
			// A date-shaped text of the same length compares as the text.
			a, _ := textArgument(val)
			b, isText := textArgument(iv)
			if !isText || !isTextValue(iv) || len(a) != len(b) || !dateShapedText(b) || temporalTypedOperand(ev, item, iv) {
				return nil, false, nil
			}
			r = a == b
		}
		if b, _ := r.(bool); b {
			found = true
		}
	}
	switch {
	case found:
		return !e.Not, true, nil
	case sawNull:
		return nil, true, nil
	}
	return e.Not, true, nil
}

// temporalTypedOperand reports an operand of a DATE/DATETIME/TIME type, by
// its value or its static type.
func temporalTypedOperand(ev Evaluator, e Expression, v interface{}) bool {
	if temporalCompared(ev, e, v) {
		return true
	}
	st, ok := ev.(StaticTemporalEvaluator)
	return ok && st.StaticTemporalType(e) != ""
}

// untypedTimeTexts compares two strings shaped like TIME values that the
// evaluator would compare as durations (fractions padded, hours past 99
// or negative ordered as times) when MySQL compares them as strings:
// unless both are TIME-typed, or one is a TIME column compared with a
// constant (which it converts to its type), '10:05:03' = '10:05:03.000',
// CAST('10:00' AS TIME) = '10:00:00.0' and a TIME column '10:00:00' =
// a VARCHAR column '10:00:00.000' are false, '100:00:00' > '99:00:00' too.
func untypedTimeTexts(ev Evaluator, e *BinaryExpr, rightExpr Expression, left, right interface{}) (interface{}, bool) {
	a, ok := textArgument(left)
	if !ok || !isTextValue(left) || !timeShapedText(a) {
		return nil, false
	}
	b, ok := textArgument(right)
	if !ok || !isTextValue(right) || !timeShapedText(b) {
		return nil, false
	}
	if len(a) == len(b) && !longTimeText(a) && !longTimeText(b) {
		return nil, false // the texts compare as the times do
	}
	lt, rt := comparedTemporalType(ev, e.Left, left), comparedTemporalType(ev, rightExpr, right)
	switch {
	case lt == "TIME" && rt == "TIME":
		return nil, false
	case lt == "TIME" && isColumnRef(e.Left) && constantOperand(rightExpr),
		rt == "TIME" && isColumnRef(rightExpr) && constantOperand(e.Left):
		return nil, false
	case lt != "" && lt != "TIME", rt != "" && rt != "TIME":
		return nil, false
	}
	c := strings.Compare(a, b)
	switch e.Operator {
	case TokenEq, TokenNullSafeEq:
		return c == 0, true
	case TokenNeq:
		return c != 0, true
	case TokenLt:
		return c < 0, true
	case TokenGt:
		return c > 0, true
	case TokenLte:
		return c <= 0, true
	case TokenGte:
		return c >= 0, true
	}
	return nil, false
}

// comparedTemporalType is the temporal type of a compared operand: a
// temporal CAST's, else the evaluator's (TemporalTypeEvaluator).
func comparedTemporalType(ev Evaluator, e Expression, v interface{}) string {
	if kind, _, ok := temporalCastKind(e); ok {
		return kind
	}
	if tt, ok := ev.(TemporalTypeEvaluator); ok && e != nil {
		return tt.TemporalType(e, v)
	}
	return ""
}

// timeShapedText reports text shaped like a TIME value: [-]h...:mm:ss[.f].
func timeShapedText(s string) bool {
	s = strings.TrimPrefix(s, "-")
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || len(s) < i+6 || s[i] != ':' || s[i+3] != ':' {
		return false
	}
	for _, j := range [...]int{i + 1, i + 2, i + 4, i + 5} {
		if s[j] < '0' || s[j] > '9' {
			return false
		}
	}
	rest := s[i+6:]
	if rest == "" {
		return true
	}
	if rest[0] != '.' {
		return false
	}
	for _, c := range rest[1:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// longTimeText reports a TIME text that does not sort as its time: a
// negative one or one past 99 hours.
func longTimeText(s string) bool {
	return strings.HasPrefix(s, "-") || strings.Index(s, ":") > 2
}

// dateShapedText reports text starting with YYYY-MM-DD.
func dateShapedText(s string) bool {
	if len(s) < 10 || s[4] != '-' || s[7] != '-' {
		return false
	}
	for _, i := range [...]int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isTemporalComparison(op TokenType) bool {
	switch op {
	case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
		return true
	}
	return false
}

// temporalComparand is tc.TemporalComparand, told through
// TemporalOperandEvaluator whether otherExpr is a constant.
func temporalComparand(tc TemporalComparisonEvaluator, col Expression, colVal, other interface{}, otherExpr Expression) (interface{}, interface{}, bool) {
	if oe, ok := tc.(TemporalOperandEvaluator); ok {
		return oe.TemporalComparandOf(col, colVal, other, otherExpr == nil || constantOperand(otherExpr))
	}
	return tc.TemporalComparand(col, colVal, other)
}

// temporalComparands applies TemporalComparand to whichever side is a
// column reference.
func temporalComparands(tc TemporalComparisonEvaluator, le, re Expression, left, right interface{}) (interface{}, interface{}) {
	if left == nil || right == nil {
		return left, right
	}
	// A truth value is the number 1 or 0: (0 = 1) >= SEC_TO_TIME(1)
	// compares 0 with the time, as 0 >= SEC_TO_TIME(1) does.
	left, right = truthAsInteger(left), truthAsInteger(right)
	if isColumnRef(le) {
		if l, r, ok := temporalComparand(tc, le, left, right, re); ok {
			return l, r
		}
	}
	if isColumnRef(re) {
		if r, l, ok := temporalComparand(tc, re, right, left, le); ok {
			return l, r
		}
	}
	// A temporal expression (CAST AS DATE, CURDATE()) compared with a
	// number compares as its type too.
	if isTemporalExprShape(le) {
		if l, r, ok := tc.TemporalComparand(le, left, right); ok {
			return l, r
		}
	}
	if isTemporalExprShape(re) {
		if r, l, ok := tc.TemporalComparand(re, right, left); ok {
			return l, r
		}
	}
	// A temporal CAST or typed literal (DATE '2024-03-05') compares a
	// string as a value of its type, as MySQL does: '2024-3-5' = DATE
	// '2024-03-05' is true (the texts differ).
	if ce, ok := tc.(TemporalCastEvaluator); ok {
		if kind, fsp, isTemporal := temporalComparisonKind(tc, le, right); isTemporal && !timeAgainstDate(tc, kind, re, right) && !timeAgainstText(tc, kind, re, right) {
			right = castTemporalText(ce, right, kind, fsp, castDateAsDatetime(tc, le, re, right))
		} else if kind, fsp, isTemporal := temporalComparisonKind(tc, re, left); isTemporal && !timeAgainstDate(tc, kind, le, left) && !timeAgainstText(tc, kind, le, left) {
			left = castTemporalText(ce, left, kind, fsp, castDateAsDatetime(tc, re, le, left))
		}
	}
	return left, right
}

// timeAgainstText reports a TIME expression (a CAST AS TIME, a TIME
// literal) compared with text that is not TIME-typed: MySQL compares
// them as strings, a TIME having no date (CAST('10:00' AS TIME) > '9:00'
// is false); only a TIME column converts a constant to its type.
func timeAgainstText(ev interface{}, kind string, e Expression, v interface{}) bool {
	if kind != "TIME" {
		return false
	}
	switch v.(type) {
	case string, fmt.Stringer:
	default:
		return false
	}
	if te, ok := ev.(TemporalTypeEvaluator); ok && te.TemporalType(e, v) == "TIME" {
		return false
	}
	if _, _, isCast := temporalCastKind(e); isCast {
		return false
	}
	return true
}

// timeAgainstDate reports a TIME kind compared with a DATE/DATETIME/
// TIMESTAMP-typed operand, which is not read as a TIME: the TIME side
// becomes a date-time (timeBesideDate).
func timeAgainstDate(ev interface{}, kind string, e Expression, v interface{}) bool {
	if kind != "TIME" {
		return false
	}
	te, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return false
	}
	switch te.TemporalType(e, v) {
	case "DATE", "DATETIME", "TIMESTAMP":
		return true
	}
	return false
}

// temporalComparisonKind is temporalCastKind, and for a function, date
// arithmetic, CASE or scalar subquery MySQL types DATE or DATETIME
// (StaticTemporalEvaluator) compared with the text other, that type:
// '2024-1-2' = DATE('2024-01-02') and = (SELECT d ...) compare as dates
// (they compared the texts). A DATETIME keeps every fractional digit,
// which comparisons pad.
func temporalComparisonKind(ev interface{}, e Expression, other interface{}) (string, int, bool) {
	if kind, fsp, ok := temporalCastKind(e); ok {
		return kind, fsp, true
	}
	switch other.(type) {
	case string, fmt.Stringer:
	default:
		return "", 0, false
	}
	switch e.(type) {
	case *FunctionCall, *SubqueryExpr, *BinaryExpr, *CaseExpr:
	default:
		return "", 0, false
	}
	st, ok := ev.(StaticTemporalEvaluator)
	if !ok {
		return "", 0, false
	}
	switch st.StaticTemporalType(e) {
	case "DATE":
		return "DATE", 0, true
	case "DATETIME":
		return "DATETIME", 6, true
	}
	return "", 0, false
}

// castDateAsDatetime reports whether a value compared with a CAST AS
// DATE is read as a DATETIME, as MySQL compares a DATE with a string
// once either side is a constant (CAST('2024-01-31' AS DATE) =
// '2024-01-31 10:11:12' is false), and with a DATETIME value always (a
// DATETIME column compared with such a cast matched every time of the
// day); a DATE compared with a string that is no constant (CAST(d AS
// DATE) = s) reads the string's date only.
func castDateAsDatetime(ev interface{}, cast, other Expression, v interface{}) bool {
	if constantOperand(cast) || constantOperand(other) {
		return true
	}
	if tt, ok := ev.(TemporalTypeEvaluator); ok && isColumnRef(other) {
		switch tt.TemporalType(other, v) {
		case "DATETIME", "TIMESTAMP":
			return true
		}
	}
	return false
}

// constantOperand reports an operand that is the same on every row: a
// literal or placeholder, or a CAST, operator or function call over
// them only.
func constantOperand(e Expression) bool {
	switch x := e.(type) {
	case *NumberLiteral, *StringLiteral, *PlaceholderExpr, *NullLiteral, *BooleanLiteral:
		return true
	case *UnaryExpr:
		return constantOperand(x.Expr)
	case *BinaryExpr:
		return constantOperand(x.Left) && constantOperand(x.Right)
	case *CastExpr:
		return constantOperand(x.Expr)
	case *FunctionCall:
		for _, a := range x.Args {
			if !constantOperand(a) {
				return false
			}
		}
		return true
	}
	return false
}

func truthAsInteger(v interface{}) interface{} {
	if b, ok := v.(bool); ok {
		if b {
			return int64(1)
		}
		return int64(0)
	}
	return v
}

// temporalCastKind reports CAST(x AS DATE | DATETIME | TIME) and typed
// literals, with the cast's precision.
func temporalCastKind(e Expression) (string, int, bool) {
	c, ok := e.(*CastExpr)
	if !ok {
		return "", 0, false
	}
	switch kind := strings.ToUpper(c.TypeName); kind {
	case "DATE", "DATETIME", "TIME":
		return kind, c.Length, true
	case "TIMESTAMP":
		return "DATETIME", c.Length, true
	}
	return "", 0, false
}

// castTemporalText converts a string compared with a temporal cast to that
// type; other values, and strings that are no such value, are kept. A
// string compared with a DATETIME(fsp) cast, or with a DATE cast where
// dateAsDatetime (castDateAsDatetime) says so, is read as a DATETIME at
// full precision, as MySQL compares them: CAST('2024-01-31' AS DATE) =
// '2024-01-31 10:11:12' is false (the string was cut to its date), and so
// is CAST('... 12.5' AS DATETIME) = '... 12.5' (the cast rounds to
// '... 13').
func castTemporalText(ce TemporalCastEvaluator, v interface{}, kind string, fsp int, dateAsDatetime bool) interface{} {
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case fmt.Stringer: // scanned text (catalog.StringBox)
		text = x.String()
	default:
		return v
	}
	if (kind == "DATE" && dateAsDatetime) || kind == "DATETIME" {
		out, err := ce.EvalTemporalCast(text, "DATETIME", 6)
		if err != nil || out == nil {
			return v
		}
		if s, isText := out.(string); isText {
			// The digits the cast's value has, so equal times compare
			// as equal texts; other digits are kept (a date compares
			// with its midnight through padDateAgainstDatetime).
			return trimDatetimeFraction(s, fsp)
		}
		return out
	}
	out, err := ce.EvalTemporalCast(text, kind, fsp)
	if err != nil || out == nil {
		return v
	}
	return out
}

// trimDatetimeFraction drops the zeros of a 'YYYY-MM-DD hh:mm:ss.ffffff'
// text's fraction past fsp digits (the whole fraction when it is all
// zeros and fsp is 0).
func trimDatetimeFraction(s string, fsp int) string {
	if len(s) <= 20 || s[19] != '.' {
		return s
	}
	frac := s[20:]
	keep := len(frac)
	if fsp < 0 {
		fsp = 0 // no precision given
	}
	for keep > fsp && frac[keep-1] == '0' {
		keep--
	}
	if keep == 0 {
		return s[:19]
	}
	return s[:20+keep]
}

// temporalInList reads the numbers of d IN (20240131, ...) as dates when
// every number in the list names one; otherwise MySQL compares none of
// them as dates (d IN (20240131, 1) is false), and neither does this.
func temporalInList(tc TemporalComparisonEvaluator, col Expression, val interface{}, list []interface{}, items []Expression) []interface{} {
	// MySQL converts the items to a TIME column's digits only when all of
	// them are constants of one kind (all strings or all numbers, no
	// NULL): t IN ('10:00:00.5', 100000) and t IN (t1, '10:00:00.47')
	// compare at full precision.
	constant := len(items) == len(list)
	kind := 0
	for i, item := range list {
		k := 0
		switch item.(type) {
		case string:
			k = 1
		case int64, float64, Decimal:
			k = 2
		}
		if !constant || k == 0 || (kind != 0 && k != kind) || !constantOperand(items[i]) {
			constant = false
			break
		}
		kind = k
	}
	var out []interface{}
	for i, item := range list {
		switch item.(type) {
		case int64, float64, Decimal, string: // strings: t IN ('9:00', ...) for TIME columns
		default:
			continue
		}
		var v interface{}
		var ok bool
		if oe, isOE := tc.(TemporalOperandEvaluator); isOE {
			_, v, ok = oe.TemporalComparandOf(col, val, item, constant)
		} else {
			_, v, ok = tc.TemporalComparand(col, val, item)
		}
		if !ok {
			if _, isText := item.(string); isText {
				continue // a string no TIME column reads: compared as it is
			}
			return list
		}
		if _, isText := v.(string); !isText {
			if _, wasText := item.(string); !wasText {
				return list // no date: the column was converted instead
			}
			// A string a YEAR column reads as a year (y IN ('24') is
			// 2024); MySQL converts no number of such a list.
		}
		if out == nil {
			out = append([]interface{}(nil), list...)
		}
		out[i] = v
	}
	if out == nil {
		return list
	}
	return out
}

func isColumnRef(e Expression) bool {
	switch e.(type) {
	case *Identifier, *QualifiedIdentifier:
		return true
	}
	return false
}

// isTextValue reports a string value (string, or a boxed string with a
// String method).
func isTextValue(v interface{}) bool {
	switch v.(type) {
	case string, fmt.Stringer:
		return true
	}
	return false
}

// intervalOperand reports whether either operand is an INTERVAL value.
func intervalOperand(left, right interface{}) bool {
	_, l := left.(IntervalValue)
	_, r := right.(IntervalValue)
	return l || r
}

// isArithmeticOperator reports + - * / %, DIV is a function.
// isBitOperator reports the binary bit operators, which read DATE,
// DATETIME and TIME operands as their numbers ('00:16:40' >> 7 is 12).
func isBitOperator(op TokenType) bool {
	switch op {
	case TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight:
		return true
	}
	return false
}

func isArithmeticOperator(op TokenType) bool {
	switch op {
	case TokenPlus, TokenMinus, TokenStar, TokenSlash, TokenPercent:
		return true
	}
	return false
}

// EnumEvaluator converts the value of an ENUM column reference to its
// position (1-based), which MySQL uses in number contexts.
type EnumEvaluator interface {
	EnumOrdinal(e Expression, v interface{}) (interface{}, bool)
}

// SetMemberEvaluator answers FIND_IN_SET(needle, e) for a SET column e:
// the position of needle among the column's members when value v holds
// it, else 0; ok is false when e is no SET column.
type SetMemberEvaluator interface {
	SetMemberPosition(e Expression, needle, v interface{}) (interface{}, bool)
}

// isGoNumber reports whether v is a number (or boolean) value.
func isGoNumber(v interface{}) bool {
	switch v.(type) {
	case int, int64, int32, float64, float32, bool, uint64:
		return true
	}
	return false
}

// allNumberLiterals reports whether every item is a number literal.
func allNumberLiterals(items []Expression) bool {
	for _, it := range items {
		if _, ok := it.(*NumberLiteral); !ok {
			return false
		}
	}
	return true
}

// numericEnumOperands reads ENUM operands as positions: always for
// arithmetic and bit operators, and for comparisons with a number.
func numericEnumOperands(ee EnumEvaluator, op TokenType, le, re Expression, left, right interface{}) (interface{}, interface{}) {
	switch op {
	case TokenPlus, TokenMinus, TokenStar, TokenSlash, TokenPercent,
		TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight:
		if v, ok := ee.EnumOrdinal(le, left); ok {
			left = v
		}
		if v, ok := ee.EnumOrdinal(re, right); ok {
			right = v
		}
	case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
		if isGoNumber(right) {
			if v, ok := ee.EnumOrdinal(le, left); ok {
				left = v
			}
		} else if isGoNumber(left) {
			if v, ok := ee.EnumOrdinal(re, right); ok {
				right = v
			}
		}
	}
	return left, right
}

// CollationEvaluator is implemented by evaluators whose columns can have a
// case-insensitive collation. A comparison (=, <, IN, BETWEEN, LIKE, ...)
// of operands for which ComparisonFold returns a Folder compares the
// values it folds instead of the values themselves.
// InListEvaluator is implemented by evaluators that can answer `x IN
// (list)` for a list of constants without comparing x with every item:
// an ORM's IN list of thousands of values was evaluated and compared item
// by item for every row. handled false means the evaluator declined and
// the list is evaluated as usual.
type InListEvaluator interface {
	EvalInList(e *InExpr, val interface{}) (result interface{}, handled bool, err error)
}

// MinInListSetItems is the IN list length from which InListEvaluator is
// consulted.
const MinInListSetItems = 32

type CollationEvaluator interface {
	// ComparisonFold is the fold of the collation a comparison of a and
	// b uses, nil when it compares byte-wise.
	ComparisonFold(a, b Expression) Folder
}

// Folder folds values as a case-insensitive collation compares them:
// Fold for comparisons and sorting, FoldLike for LIKE (one folded
// character per character, so '_' keeps matching one).
type Folder interface {
	Fold(v interface{}) interface{}
	FoldLike(v interface{}) interface{}
}

// comparisonFold is ev's CollationEvaluator fold of a and b, nil without
// one.
func comparisonFold(ev Evaluator, a, b Expression) Folder {
	if ce, ok := ev.(CollationEvaluator); ok {
		return ce.ComparisonFold(a, b)
	}
	return nil
}

func isCollatedComparison(op TokenType) bool {
	switch op {
	case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
		return true
	}
	return false
}

// CollateChecker is implemented by evaluators that check `operand
// COLLATE name` as MySQL does: an unknown collation is 1273, one of
// another character set than the operand's 1253.
type CollateChecker interface {
	CheckCollate(operand Expression, collation string) error
}

// CollateFunction is the function name `expr COLLATE name` and `BINARY
// expr` (collation "binary") parse to: the value of its first argument,
// compared under the collation named by the second.
const CollateFunction = "COLLATE"

// UnaryExpr represents a unary expression
type UnaryExpr struct {
	Operator TokenType
	Expr     Expression
}

func (e *UnaryExpr) nodeType() string { return "UnaryExpr" }
func (e *UnaryExpr) expressionNode()  {}
func (e *UnaryExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if e.Operator == TokenBitNot {
		if be, ok := ev.(BinaryStringEvaluator); ok && be.IsBinaryString(e.Expr) {
			if x, changed := branchAsBinary(e.Expr); changed {
				// ~IF(1, 0x41, 2) inverts the IF's bytes: 0xBE.
				ue := *e
				ue.Expr = x
				return ue.Evaluate(ev)
			}
		}
	}
	if e.Operator == TokenMinus || e.Operator == TokenPlus || e.Operator == TokenBitNot || e.Operator == TokenNot {
		if x, changed, err := hexBranchOperand(ev, e.Expr); err != nil || changed {
			if err != nil {
				return nil, err
			}
			ue := *e
			if e.Operator == TokenMinus || e.Operator == TokenPlus {
				x = chosenHexAsDouble(x, true) // -IF(1, 0x41, 2) is the DOUBLE -65
			}
			ue.Expr = x
			return ue.Evaluate(ev)
		}
	}
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if e.Operator == TokenBitNot && binaryBitOperand(ev, e.Expr, val) {
		b := []byte(binaryBitBytes(val))
		for i := range b {
			b[i] = ^b[i]
		}
		return string(b), nil // ~CHAR(1, 254) is 0xFE01
	}
	if h, ok := IsHexLiteral(e.Expr); ok && (e.Operator == TokenMinus || e.Operator == TokenPlus || e.Operator == TokenBitNot || e.Operator == TokenNot) {
		val = h.HexNumber()
	}
	if e.Operator == TokenBitNot {
		if val, err = bitIntegerOperand(ev, e.Expr, val); err != nil {
			return nil, err
		}
	}
	if e.Operator == TokenNot {
		if t, ok := jsonLogicalOperand(ev, e.Expr, val); ok {
			val = t
		}
	}
	if (e.Operator == TokenMinus || e.Operator == TokenPlus || e.Operator == TokenBitNot) && isTextValue(val) {
		// -d of a DATE/DATETIME/TIME column is minus its number
		// (-20240131100000), as in arithmetic; it read the leading 2024.
		if te, ok := ev.(TemporalNumberEvaluator); ok {
			if v, ok := te.TemporalNumber(e.Expr, val); ok {
				val = v
				if e.Operator == TokenMinus {
					// MySQL negates a temporal value as a DOUBLE
					// (Item_func_neg of a string result): JSON_ARRAY(-d)
					// is [-20240131000000.0], -TIME(d) of midnight -0.
					if f, ok := plainFloat(v); ok {
						return -f, nil
					}
				}
			}
		}
	}
	if x, ok := val.(int64); ok && x == math.MinInt64 && e.Operator == TokenMinus && (numericLiteral(e.Expr) || constantOperand(e.Expr)) {
		// -(-9223372036854775808) of a constant is a DECIMAL in MySQL
		// (Item_func_neg::resolve_type: -(-9223372036854775807 - 1) is
		// 9223372036854775808); only a column's negation overflows (1690).
		return uint64(1) << 63, nil
	}
	if x, ok := val.(int64); ok && x == math.MinInt64 && e.Operator == TokenMinus {
		if text, known := errorExprText(ev, e.Expr); known {
			return nil, fmt.Errorf("BIGINT value is out of range in '-(%s)'", text) //nolint:staticcheck // MySQL's message (1690)
		}
	}
	if u, ok := val.(uint64); ok && u >= 1<<63 && e.Operator == TokenMinus {
		return negateUnsigned(ev, e.Expr, u)
	}
	return ev.EvalUnaryExpr(val, e.Operator)
}

// negateUnsigned is -x of a BIGINT UNSIGNED value u past BIGINT, as MySQL
// 8.4's Item_func_neg types it: a constant is a DECIMAL
// (-CAST(~1 AS UNSIGNED) is -18446744073709551614; the literal
// 9223372036854775808 negates to BIGINT's least value), another operand
// a BIGINT, which overflows (1690) past -2^63.
func negateUnsigned(ev Evaluator, operand Expression, u uint64) (interface{}, error) {
	if u == 1<<63 {
		if _, literal := operand.(*NumberLiteral); literal || !constantOperand(operand) {
			return int64(math.MinInt64), nil
		}
	}
	if constantOperand(operand) {
		return Decimal("-" + strconv.FormatUint(u, 10)), nil
	}
	text, ok := errorExprText(ev, operand)
	if !ok {
		text = strconv.FormatUint(u, 10)
	}
	return nil, fmt.Errorf("BIGINT value is out of range in '-(%s)'", text)
}

// numericLiteral reports a number literal, possibly signed.
func numericLiteral(e Expression) bool {
	switch x := e.(type) {
	case *NumberLiteral:
		return true
	case *UnaryExpr:
		return (x.Operator == TokenMinus || x.Operator == TokenPlus) && numericLiteral(x.Expr)
	}
	return false
}

// FunctionCall represents a function call
type FunctionCall struct {
	Name     string
	Args     []Expression
	Distinct bool // for COUNT(DISTINCT col)
	OrderBy  []*OrderByExpr
	Filter   Expression
	// ScaledResult marks an IF that is a select item: its DECIMAL branch's
	// value keeps the branch's scale (scaledBranchValue).
	ScaledResult bool
	// BranchText marks an IF read by a string function: the branch's
	// scale is kept even next to a DOUBLE branch (markBranchText).
	BranchText bool
	// SetOpItem marks an IF, CASE, IFNULL or COALESCE select item of a
	// set operation branch (markSetOpBranchItems): it is a DECIMAL of
	// its widest branch's scale there, as MySQL's temporary table
	// column is.
	SetOpItem bool
	// OuterAggregate marks an aggregate in a nested query whose arguments
	// read only columns of an enclosing query: it is that query's
	// aggregate, as in MySQL (SELECT (SELECT COUNT(*) FROM c WHERE c.z <
	// SUM(a.x)) FROM a). Set by the catalog on its copy of the statement.
	OuterAggregate bool
	// BinaryCollation marks the call as the argument of MD5/SHA1/SHA2, which
	// set it to their charset's binary collation (checksumBinaryArgument).
	BinaryCollation bool
	// GroupConcatList marks the CONCAT that GROUP_CONCAT(a, b, ...) builds
	// from its expressions, which MySQL's view text writes as
	// GROUP_CONCAT's own list.
	GroupConcatList bool
	// Extract marks the call EXTRACT(unit FROM x) is parsed to (YEAR(x)
	// for EXTRACT(YEAR FROM x)): EXTRACT's result is a signed BIGINT,
	// where YEAR(x) is an unsigned YEAR, and its text is EXTRACT's.
	Extract bool
}

// checksumCollationFunctions compare strings under their own collation,
// which MD5, SHA, SHA1 and SHA2 set to the binary one when such a call is
// their argument: MD5(LOCATE('B', 'abc')) hashes '0' in MySQL 8.4, as
// does MD5(GREATEST('a', 'B')) 'a'.
var checksumCollationFunctions = map[string]bool{
	"INSTR": true, "LOCATE": true, "POSITION": true, "FIELD": true, "GREATEST": true, "LEAST": true,
}

// checksumBinaryArgument is e with its argument marked BinaryCollation
// when e is a checksum function over one of checksumCollationFunctions.
func (e *FunctionCall) checksumBinaryArgument() (*FunctionCall, bool) {
	switch strings.ToUpper(e.Name) {
	case "MD5", "SHA", "SHA1", "SHA2":
	default:
		return e, false
	}
	if len(e.Args) == 0 {
		return e, false
	}
	inner, ok := e.Args[0].(*FunctionCall)
	if !ok || inner.BinaryCollation || !checksumCollationFunctions[strings.ToUpper(inner.Name)] {
		return e, false
	}
	marked := *inner
	marked.BinaryCollation = true
	out := *e
	out.Args = append([]Expression{&marked}, e.Args[1:]...)
	return &out, true
}

func (e *FunctionCall) nodeType() string { return "FunctionCall" }
func (e *FunctionCall) expressionNode()  {}

// BoolEvaluator is an optional extension of Evaluator that converts an
// evaluated value to a SQL boolean. Lazily evaluated CASE/IIF conditions use
// it so truthiness matches the engine's coercion rules.
type BoolEvaluator interface {
	EvalBool(val interface{}) bool
}

// evalConditionTruthy reports whether an evaluated condition value counts as
// true. It defers to the evaluator's own coercion rules when available.
// evalConditionOperand evaluates a condition; a hex or bit literal is its
// number there, as in MySQL (CASE WHEN 0x41 is true: 'A' as text is not).
func evalConditionOperand(ev Evaluator, e Expression) (interface{}, error) {
	if x, changed, err := hexBranchOperand(ev, e); err != nil || changed {
		if err != nil {
			return nil, err
		}
		return evalConditionOperand(ev, x)
	}
	if h, ok := IsHexLiteral(e); ok {
		return h.HexNumber(), nil
	}
	v, err := e.Evaluate(ev)
	if err != nil || v == nil {
		return v, err
	}
	kind := jsonOperandKind(e)
	if kind == 0 {
		kind = jsonColumnKind(ev, e)
	}
	if kind != 0 {
		if n, ok := jsonIntCondition(v, kind); ok {
			return n, nil
		}
	}
	if t, ok := temporalTruth(ev, e, v); ok {
		return t, nil // IF(TIME(...), ...): the time's number
	}
	return v, nil
}

func evalConditionTruthy(ev Evaluator, v interface{}) bool {
	if v == nil {
		return false
	}
	if be, ok := ev.(BoolEvaluator); ok {
		return be.EvalBool(v)
	}
	switch n := v.(type) {
	case bool:
		return n
	case int:
		return n != 0
	case int64:
		return n != 0
	case float64:
		return n != 0
	case string:
		return n != ""
	}
	return true
}

// BinaryColumnEvaluator is implemented by evaluators that know whether an
// expression is a binary string column (BLOB, BINARY, VARBINARY).
type BinaryColumnEvaluator interface {
	IsBinaryStringColumn(e Expression) bool
}

// ExprCollationEvaluator is implemented by evaluators that know the
// collation an expression's syntax gives it (COLLATION(col)).
type ExprCollationEvaluator interface {
	ExprCollationName(e Expression) (string, bool)
}

// ReportedCollationEvaluator gives the collation COLLATION() and CHARSET()
// report for an expression, which keeps character sets the engine stores
// as utf8mb4 (CONVERT(x USING latin1) is latin1_swedish_ci).
type ReportedCollationEvaluator interface {
	ReportedCollationName(e Expression) (string, bool)
}

// reportedCollation is ev's reported collation of e, else its collation.
func reportedCollation(ev Evaluator, e Expression) (string, bool) {
	if re, ok := ev.(ReportedCollationEvaluator); ok {
		return re.ReportedCollationName(e)
	}
	if ce, ok := ev.(ExprCollationEvaluator); ok {
		return ce.ExprCollationName(e)
	}
	return "", false
}

func (e *FunctionCall) Evaluate(ev Evaluator) (interface{}, error) {
	// Guard-style functions must evaluate their arguments lazily: an argument
	// that the guard makes unreachable (e.g. the 1/0 in COALESCE(a, 1/0) when
	// a is non-NULL) must never run. All other functions evaluate eagerly.
	if len(e.Args) == jsonValueClauseArgs && strings.EqualFold(e.Name, "JSON_VALUE") {
		return e.evalJSONValueClauses(ev)
	}
	if v, ok, err := e.unquoteExtract(ev); ok || err != nil {
		return v, err
	}
	if marked, ok := e.checksumBinaryArgument(); ok {
		return marked.Evaluate(ev)
	}
	switch strings.ToUpper(e.Name) {
	case "COALESCE", "IFNULL":
		for _, arg := range e.Args {
			v, err := arg.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			if v != nil {
				v = stringTypedBranchValue(e.Args, arg, v, ev)
				if e.ScaledResult {
					v = scaledBranchValue(e.Args, arg, v, ev, e.BranchText)
				}
				return v, nil
			}
		}
		return nil, nil
	case "UPPER", "UCASE", "LOWER", "LCASE":
		// A binary string (BLOB, BINARY, VARBINARY column) keeps its case,
		// as in MySQL; its text values are strings like any other.
		if be, ok := ev.(BinaryColumnEvaluator); ok && len(e.Args) == 1 && be.IsBinaryStringColumn(e.Args[0]) {
			return e.Args[0].Evaluate(ev)
		}
	case CollateFunction:
		if cc, ok := ev.(CollateChecker); ok && len(e.Args) == 2 {
			if lit, ok := e.Args[1].(*StringLiteral); ok {
				if err := cc.CheckCollate(e.Args[0], lit.Value); err != nil {
					return nil, err
				}
			}
		}
		// BINARY 5 is the binary string '5' (HEX(BINARY 5) is 35), as
		// CAST(5 AS BINARY): a number's text, DECIMALs at their scale.
		if lit, ok := e.Args[1].(*StringLiteral); ok && len(e.Args) == 2 && lit.Value == "binary" {
			v, err := e.Args[0].Evaluate(ev)
			if err != nil || v == nil {
				return v, err
			}
			switch v.(type) {
			case string, []byte:
				return v, nil
			}
			return binaryCastText(JSONExtractionText(e.Args[0], StringContextText(e.Args[0], v, ev))), nil
		}
	case "COLLATION", "CHARSET":
		// A binary string by syntax (hex literal, BINARY x, CAST AS
		// BINARY, UNHEX(...), a BLOB column) is 'binary' for both.
		if be, ok := ev.(BinaryStringEvaluator); ok && len(e.Args) == 1 && be.IsBinaryString(e.Args[0]) {
			return "binary", nil
		}
	}
	switch strings.ToUpper(e.Name) {
	case "COLLATION":
		// COLLATION(col) is the column's collation, not the value's.
		if len(e.Args) == 1 {
			if name, ok := reportedCollation(ev, e.Args[0]); ok {
				return name, nil
			}
		}
	case "CHARSET":
		// CHARSET(col) is the character set of the column's collation:
		// binary for a VARBINARY/BLOB column.
		if len(e.Args) == 1 {
			if name, ok := reportedCollation(ev, e.Args[0]); ok {
				if cs, _, found := strings.Cut(name, "_"); found {
					return cs, nil
				}
				return name, nil
			}
		}
	case "IIF", "IF":
		if len(e.Args) == 3 {
			cond, err := evalConditionOperand(ev, e.Args[0])
			if err != nil {
				return nil, err
			}
			branch := e.Args[2]
			if evalConditionTruthy(ev, cond) {
				branch = e.Args[1]
			}
			v, err := branch.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			v = stringTypedBranchValue(e.Args[1:], branch, v, ev)
			if e.ScaledResult {
				v = scaledBranchValue(e.Args[1:], branch, v, ev, e.BranchText)
			}
			return v, nil
		}
	}
	if fc, changed, err := e.withChosenBranches(ev); err != nil || changed {
		if err != nil {
			return nil, err
		}
		return fc.Evaluate(ev)
	}
	if err := regexpCharsetMismatch(e.Name, e.Args, ev); err != nil {
		// Before the arguments: MySQL refuses the call when it resolves
		// it, so REGEXP_REPLACE(NULL, 'b', 0x61) fails too.
		return nil, err
	}
	args := make([]interface{}, len(e.Args))
	var early []bool // arguments read before the loop below
	if regexpFunctions[strings.ToUpper(e.Name)] && len(e.Args) > 1 {
		// MySQL reads a regexp function's constant pattern, replacement
		// and match type when it resolves the call, before the subject:
		// REGEXP_LIKE(LPAD('a', 9, 0xE282), NULL) is NULL, not 3854.
		early = make([]bool, len(e.Args))
		for i := 1; i < len(e.Args); i++ {
			if !constantOperand(e.Args[i]) {
				continue
			}
			v, err := e.Args[i].Evaluate(ev)
			if err != nil {
				return nil, err
			}
			if v == nil {
				return nil, nil
			}
			args[i], early[i] = v, true
		}
	}
	for i, arg := range e.Args {
		if early != nil && early[i] {
			continue
		}
		if i > 0 && choiceArgumentSkipped(e.Name, e.Args, args[0], i, ev) {
			continue // ELT/MAKE_SET read only the strings chosen
		}
		v, err := arg.Evaluate(ev)
		if err != nil {
			return nil, err
		}
		args[i] = v
		if v == nil && i+1 < len(e.Args) && nullArgumentStops(e.Name, i, len(e.Args)) {
			// MySQL reads no argument after this NULL (null_argument_stop.go).
			return nullStopResult(e.Name), nil
		}
	}
	if v, ok := zeroDateAddTime(e, args, ev); ok {
		return v, nil
	}
	if zeroDateTextFunctions[strings.ToUpper(e.Name)] && len(args) > 0 {
		if zr, ok := ev.(ZeroDateTextEvaluator); ok && zr.RefusedZeroDateText(e.Args[0], args[0]) {
			return nil, nil
		}
	}
	if len(args) == 1 && strings.EqualFold(e.Name, "BIT_COUNT") && binaryBitOperand(ev, e.Args[0], args[0]) {
		n := int64(0)
		for _, c := range []byte(binaryBitBytes(args[0])) {
			n += int64(bits.OnesCount8(c))
		}
		return n, nil // BIT_COUNT(CHAR(255, 1)) is 9: the string's bits
	}
	if jc, ok := ev.(JSONArgumentChecker); ok && len(e.Args) == len(args) && len(e.Name) > 4 {
		if err := jc.CheckJSONArguments(strings.ToUpper(e.Name), e.Args, args); err != nil {
			return nil, err
		}
	}
	embedJSONArguments(e.Name, e.Args, args, ev)
	jsonExtractionsAsText(e.Name, e.Args, args)
	jsonExtractionsAsDocuments(e.Name, e.Args, args)
	// Integer parameters first: a DECIMAL length must not become its
	// text ('1.5', read as 1) before it is rounded.
	if err := integerArgumentOverflow(e.Name, e.Args, args, ev); err != nil {
		return nil, err
	}
	integerArguments(e.Name, e.Args, args, ev, false)
	hexNumberArguments(e.Name, e.Args, args)
	textOfDecimalArguments(e.Name, e.Args, args, ev)
	if strings.EqualFold(e.Name, "XOR") {
		// XOR reads JSON operands as WHERE, AND and OR do: an object is
		// true (j XOR 0 was 0).
		for i := 0; i < len(args) && i < len(e.Args); i++ {
			if t, ok := jsonLogicalOperand(ev, e.Args[i], args[i]); ok {
				args[i] = t
			}
		}
	}
	if up := strings.ToUpper(e.Name); (up == "IS_TRUE" || up == "IS_FALSE") && len(args) == 1 && len(e.Args) == 1 {
		// IS TRUE reads JSON as WHERE does, JSON columns included
		// (j IS TRUE of a JSON false was 0; MySQL: 1).
		if t, ok := jsonLogicalOperand(ev, e.Args[0], args[0]); ok {
			args[0] = t
		}
		if h, ok := IsHexLiteral(e.Args[0]); ok {
			args[0] = h.HexNumber() // a condition reads a hex literal as its number
		}
	}
	// ROUND of a DATE/DATETIME/TIME value rounds its number as a DOUBLE,
	// half to even: ROUND(CAST('... 13:45:10.5' AS DATETIME(1))) ends in 10.
	temporalRound := strings.EqualFold(e.Name, "ROUND") && len(args) > 0 && len(e.Args) == len(args) &&
		isTextValue(args[0]) && temporalTyped(ev, e.Args[0], args[0])
	// So does FORMAT: FORMAT(TIME('10:00:00.5'), 0) is 100,000.
	temporalFormat := strings.EqualFold(e.Name, "FORMAT") && len(args) > 1 && len(e.Args) == len(args) &&
		isTextValue(args[0]) && temporalTyped(ev, e.Args[0], args[0])
	if up := strings.ToUpper(e.Name); hexNumberFunctions[up] {
		e.temporalArgsAsNumbers(ev, args)
	}
	enumArgsAsNumbers(e.Name, e.Args, args, ev)
	integerArguments(e.Name, e.Args, args, ev, true)
	noteIntegerTextArguments(e.Name, e.Args, args, ev)
	if err := absOverflow(ev, e, args); err != nil {
		return nil, err
	}
	if strings.EqualFold(e.Name, "FIND_IN_SET") && len(e.Args) == 2 && len(args) == 2 {
		// FIND_IN_SET('c', set_col) is the member's position in the
		// SET's definition when the value holds it (MySQL's bit
		// arithmetic for a constant), not its place in the value's text.
		if _, lit := e.Args[0].(*StringLiteral); lit {
			if se, ok := ev.(SetMemberEvaluator); ok {
				if pos, ok := se.SetMemberPosition(e.Args[1], args[0], args[1]); ok {
					return pos, nil
				}
			}
		}
	}
	if strings.EqualFold(e.Name, "XOR") || hexNumberFunctions[strings.ToUpper(e.Name)] {
		for i, a := range e.Args {
			if h, ok := IsHexLiteral(a); ok && i < len(args) {
				args[i] = h.HexNumber() // a condition reads a hex literal as its number
			}
		}
	}
	if err := unsignedDivError(ev, e, args); err != nil {
		return nil, err
	}
	if v, ok := temporalExtreme(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	if v, ok := jsonExtreme(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	numbers := mixedExtremeText(e.Name, e.Args, args, ev)
	doubleExtremeArguments(e, args, ev)
	if v, ok := foldedExtreme(e.Name, e.Args, args, numbers, ev); ok && !e.BinaryCollation {
		return v, nil
	}
	if temporalRound {
		if v, ok := roundTemporalDouble(e.Args, args, ev); ok {
			return v, nil
		}
	}
	if v, ok := roundApproximate(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	if strings.EqualFold(e.Name, "FORMAT") && len(e.Args) >= 2 && len(args) >= 2 {
		// FORMAT of a DOUBLE rounds it as ROUND does (half to even):
		// FORMAT(2.5e0, 0) is 2.
		// A DOUBLE rounding to zero from below keeps its sign
		// (FORMAT(-0.4e0, 0) is -0); an exact zero has none. Negative
		// decimals are 0: FORMAT('2024', -1) is 2,024, not 2,020.
		switch d := args[1].(type) {
		case int64:
			if d < 0 {
				args[1] = int64(0)
			}
		case float64:
			if d < 0 {
				args[1] = float64(0)
			}
		}
		if v, ok := roundTemporalFormat(temporalFormat, args[0], args[1]); ok {
			args[0] = v
		} else if v, ok := roundApproximate("ROUND", e.Args[:2], args[:2], ev); ok && v != nil {
			args[0] = v
		} else if f, isFloat := args[0].(float64); isFloat && f == 0 {
			args[0] = float64(0)
		}
	}
	if strings.EqualFold(e.Name, "FROM_UNIXTIME") && len(e.Args) >= 1 && len(args) >= 1 {
		// The result keeps the argument's decimals, zeros too:
		// FROM_UNIXTIME(1703980800.000) ends in .000 (a float64 lost them).
		var f float64
		isNumber := true
		switch x := args[0].(type) {
		case float64:
			f = x
		case int64:
			f = float64(x)
		default:
			isNumber = false
		}
		if isNumber {
			if s, ok := decimalScaleOf(e.Args[0], ev); ok && s > 0 {
				args[0] = Decimal(FloatAtScale(f, s))
			} else if s := unixTimestampDigits(e.Args[0], ev); s > 0 {
				// FROM_UNIXTIME(UNIX_TIMESTAMP(dt)) of a DATETIME(3):
				// the date-time's digits (2023-12-31 00:00:00.000).
				args[0] = Decimal(strconv.FormatFloat(f, 'f', s, 64))
			}
		}
	}
	precise := preciseTimeArguments(e, args, ev)
	if strings.EqualFold(e.Name, "SEC_TO_TIME") && len(e.Args) == 1 && len(args) == 1 {
		// A DOUBLE argument gives six fractional digits, as text does
		// (SEC_TO_TIME(1e3) is 00:16:40.000000): passed on as its text.
		if _, _, branched := branchResultScale(e.Args[0], ev); branched {
			timeFractionArgument(e.Args, args, 0, ev) // SEC_TO_TIME(IF(c, 0, 2.5)) is 00:00:00.0
		} else if f, isFloat := args[0].(float64); isFloat && ApproximateExpr(e.Args[0], ev) {
			args[0] = strconv.FormatFloat(f, 'f', -1, 64)
		} else if n, isInt := args[0].(int64); isInt && ApproximateExpr(e.Args[0], ev) {
			args[0] = strconv.FormatInt(n, 10) // a whole DOUBLE: SEC_TO_TIME(CEIL('1'))
		} else if s, ok := decimalScaleOf(e.Args[0], ev); ok && s > 0 && isFloat {
			args[0] = Decimal(FloatAtScale(f, s)) // its scale shows
		} else if ok && s > 0 && isInt {
			args[0] = Decimal(FloatAtScale(float64(n), s)) // a whole DECIMAL column value: 1.00
		} else if ok && s > 0 {
			switch args[0].(type) {
			case uint64, Decimal:
				args[0] = decimalAtScale(args[0], min(s, 6)) // past BIGINT: 838:59:59.00
			}
		}
	}
	timeFractionArguments(e.Name, e.Args, args, ev)
	if positions, ok := timeAsDateArguments[strings.ToUpper(e.Name)]; ok && len(e.Args) == len(args) {
		timeArgumentsAsDatetimes(positions, e.Args, args, ev)
	}
	if strings.EqualFold(e.Name, "TIMEDIFF") && len(e.Args) == len(args) {
		dateArgumentsAsDatetimes(e.Args, args, ev)
	}
	if dateAsTimeFunctions[strings.ToUpper(e.Name)] && len(e.Args) > 0 && len(args) > 0 {
		args[0] = dateAsMidnight(e.Args[0], args[0], ev)
	}
	switch strings.ToUpper(e.Name) {
	case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
		if len(e.Args) == 2 && len(args) == 2 {
			interval := args[1]
			if _, isInterval := interval.(IntervalValue); !isInterval {
				interval = IntervalValue{Unit: "DAY"} // ADDDATE(t, n): n days
			}
			args[0] = timeForDateInterval(ev, e.Args[0], args[0], interval)
		}
	}
	if strings.EqualFold(e.Name, "FIELD") && len(e.Args) == len(args) {
		fieldHexNumbers(e.Args, args)
	}
	if strings.EqualFold(e.Name, "MOD") && len(e.Args) == 2 && len(args) == 2 {
		// MOD(x, y) is x % y, exact past 2^53 for DECIMAL operands.
		mod := &BinaryExpr{Left: e.Args[0], Operator: TokenPercent, Right: e.Args[1]}
		if v, ok, err := approximateArithmetic(ev, mod, args[0], args[1]); ok {
			return v, err // a DOUBLE operand: fmod
		}
		if v, ok := decimalArithmeticExact(ev, mod, args[0], args[1]); ok {
			return v, nil
		}
	}
	if up := strings.ToUpper(e.Name); (up == "CONV" || up == "BIN" || up == "OCT") && len(args) > 0 && len(e.Args) == len(args) {
		// CONV reads its number as text: a DOUBLE's is MySQL's, so
		// BIN(1e19) reads "1e19" up to the exponent, 1.
		if f, isFloat := args[0].(float64); isFloat && ApproximateExpr(e.Args[0], ev) {
			args[0] = MySQLDoubleText(f)
		} else if d, isDecimal := args[0].(Decimal); isDecimal {
			args[0] = string(d) // BIN(12345678901234567.5): its digits, not a float64's
		}
	}
	if (strings.EqualFold(e.Name, "BIT_COUNT") || strings.EqualFold(e.Name, "HEX")) && len(e.Args) == 1 && len(args) == 1 {
		var err error
		if args[0], err = bitIntegerOperand(ev, e.Args[0], args[0]); err != nil {
			return nil, err
		}
	}
	if (strings.EqualFold(e.Name, "BIT_COUNT") || strings.EqualFold(e.Name, "HEX")) && len(e.Args) == 1 && len(args) == 1 {
		// A DOUBLE is rounded half to even, as the bit operators read it
		// (BIT_COUNT(2.5e0) counts 2's bits, HEX(2.5e0) is 2).
		if f, isFloat := args[0].(float64); isFloat && ApproximateExpr(e.Args[0], ev) {
			args[0] = math.RoundToEven(f)
		}
	}
	capDecimalRoundDigits(e.Name, e.Args, args, ev)
	if v, ok := truncateDecimalFloat(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	if !e.BinaryCollation {
		foldedNumberArguments(e.Name, e.Args, args, ev)
	}
	if err := binarySubstringError(e.Name, e.Args, args, ev); err != nil && !e.BinaryCollation {
		return nil, err
	}
	if v, ok := binaryOrd(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	if v, ok := foldedLocate(e.Name, e.Args, args, ev); ok && !e.BinaryCollation {
		return v, nil
	}
	if v, ok := foldedFindInSet(e.Name, e.Args, args, ev); ok && !e.BinaryCollation {
		return v, nil
	}
	if strings.EqualFold(e.Name, "COERCIBILITY") && len(e.Args) == 1 && len(args) == 1 {
		return coercibility(e.Args[0], args[0], ev), nil
	}
	if v, ok := binaryCaseConversion(e.Name, e.Args, args, ev); ok {
		return v, nil
	}
	if v, ok, err := nullIfByEquality(e, args, ev); ok {
		return v, err
	}
	if !e.BinaryCollation {
		foldCollatedArguments(e.Name, e.Args, args, ev)
	}
	caseInsensitiveRegexp(e.Name, e.Args, args, ev)
	if err := regexpPatternOfNullSubject(e.Name, args, ev); err != nil {
		return nil, err
	}
	if len(args) == 1 && strings.EqualFold(e.Name, "RAND") {
		if !constantSeed(e.Args[0]) {
			// RAND(col): MySQL seeds the generator again on every row, so
			// each value is the first of its seed's sequence.
			return ev.EvalFunctionCall("RAND_RESEED", args, false)
		}
		// RAND(N): each RAND item has its own sequence, as in MySQL
		// (SELECT RAND(1), RAND(1) gives one value twice); the call site
		// names it.
		return ev.EvalFunctionCall("RAND_SEQ", []interface{}{args[0], randSite(e)}, false)
	}
	if len(args) == 2 && len(e.Args) == 2 {
		switch strings.ToUpper(e.Name) {
		case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
			if _, isInterval := args[1].(IntervalValue); !isInterval && args[1] != nil {
				// ADDDATE(d, n) is ADDDATE(d, INTERVAL n DAY): n rounds
				// half away from zero (1.5 is 2 days, it was 1) and the
				// result is typed like the INTERVAL form's.
				if iv, ok := daysInterval(e.Args[1], args[1]); ok {
					args[1] = iv
				}
			}
			args[1] = markTypedInterval(args[1], e.Args[0], args[0], ev)
		}
	}
	byteWise := binaryByteArguments(e.Name, e.Args, args, ev)
	binarySoundexArgument(e, args, ev)
	v, err := ev.EvalFunctionCall(e.Name, args, e.Distinct)
	if err != nil && len(e.Args) == 2 && len(args) == 2 && strings.EqualFold(e.Name, "INTDIV") && err.Error() == "BIGINT value is out of range in DIV" {
		// MySQL names the expression: '(9223372036854775807 DIV 0.5)'.
		err = fmt.Errorf("BIGINT value is out of range in '(%s DIV %s)'", operandText(ev, e.Args[0], args[0]), operandText(ev, e.Args[1], args[1])) //nolint:staticcheck // MySQL's message (1690)
	}
	if err != nil && strings.HasPrefix(err.Error(), "DOUBLE value is out of range in '"+strings.ToLower(e.Name)+"(") {
		// MySQL names the call as written: 'exp(1e3)', not 'exp(1000)'.
		if text, ok := errorExprText(ev, e); ok {
			err = fmt.Errorf("DOUBLE value is out of range in '%s'", text) //nolint:staticcheck // MySQL's message (1690)
		}
	}
	if err == nil {
		noteInvalidArgument(ev, e, args, v)
	}
	if err == nil && precise != nil {
		v = preciseTimeResult(ev, e, precise, v)
	}
	if err == nil && byteWise {
		v = bytesOfRunes(v)
	}
	if err == nil {
		v = untypedAddTimeResult(e, args, v, ev)
	}
	if err == nil && jsonLayoutFunctions[strings.ToUpper(e.Name)] {
		v = MySQLJSONLayout(v)
	}
	if err == nil {
		v = exactFloorCeil(e, v, ev)
	}
	return v, err
}

// untypedAddTimeResult writes ADDTIME/SUBTIME of a first argument that is
// no DATE/DATETIME/TIME value (a string or a number) as MySQL's string
// result: six fractional digits when there are microseconds, none
// otherwise (ADDTIME('00:00:01.5', 1) is '00:00:02.500000' and
// ADDTIME('00:00:01.000', '1') '00:00:02'). A temporal first argument
// keeps the wider argument's digits.
func untypedAddTimeResult(e *FunctionCall, args []interface{}, v interface{}, ev Evaluator) interface{} {
	text, ok := v.(string)
	if !ok || len(e.Args) != 2 || len(args) != 2 {
		return v
	}
	switch strings.ToUpper(e.Name) {
	case "ADDTIME", "SUBTIME":
	default:
		return v
	}
	if tt, ok := ev.(TemporalTypeEvaluator); !ok || tt.TemporalType(e.Args[0], args[0]) != "" {
		return v
	}
	dot := strings.LastIndexByte(text, '.')
	if dot < 0 || strings.ContainsAny(text[dot+1:], ":- ") {
		return v
	}
	frac := text[dot+1:]
	if strings.Trim(frac, "0") == "" {
		return text[:dot]
	}
	if len(frac) < 6 {
		return text + strings.Repeat("0", 6-len(frac))
	}
	return v
}

// exactFloorCeil returns FLOOR/CEIL of an exact number (an integer or a
// DECIMAL) as an integer, as MySQL types it (BIGINT, or DECIMAL(n,0) past
// 18 digits): the float64 the function computes made clients read 9 as a
// DOUBLE. FLOOR/CEIL of a DOUBLE stays a DOUBLE.
func exactFloorCeil(e *FunctionCall, v interface{}, ev Evaluator) interface{} {
	f, ok := v.(float64)
	if !ok || len(e.Args) != 1 || f != math.Trunc(f) || math.Abs(f) >= 9.2e18 {
		return v
	}
	switch strings.ToUpper(e.Name) {
	case "FLOOR", "CEIL", "CEILING":
	default:
		return v
	}
	if approximateExpr(e, ev, 0) {
		return v // a DOUBLE or string argument: CEIL('-0.2') is -0
	}
	return int64(f)
}

// temporalArgsAsNumbers reads the DATE/DATETIME/TIME column (or temporal
// function) arguments of a numeric function as their numbers, like the
// arithmetic operators: dt DIV 1, ABS(d) and ROUND(d) of '2024-01-31' are
// 20240131 (ABS gave the text and ROUND the year).
func (e *FunctionCall) temporalArgsAsNumbers(ev Evaluator, args []interface{}) {
	te, ok := ev.(TemporalNumberEvaluator)
	if !ok {
		return
	}
	for i, a := range e.Args {
		if i < len(args) && isTextValue(args[i]) {
			if v, ok := te.TemporalNumber(a, args[i]); ok {
				args[i] = v
			}
		}
	}
}

// enumNumberArgs lists the argument positions of string functions that
// MySQL reads as numbers (LEFT's length, ELT's index); numeric functions
// (hexNumberFunctions, FORMAT) read every argument as a number.
var enumNumberArgs = map[string][]int{
	"ELT": {0}, "SPACE": {0}, "LEFT": {1}, "RIGHT": {1}, "REPEAT": {1},
	"LPAD": {1}, "RPAD": {1}, "SUBSTR": {1, 2}, "SUBSTRING": {1, 2},
	"MID": {1, 2}, "INSERT": {1, 2},
}

// enumArgsAsNumbers reads ENUM (and SET) column arguments that a function
// takes as numbers as their positions (bit masks), as MySQL does:
// ABS(e), ROUND(e), LEFT(s, e) and ELT(e, ...) of the second ENUM member
// use 2. They used the member's text, so they returned 0, an empty string or NULL and
// MOD(e, 2) failed.
func enumArgsAsNumbers(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	ee, ok := ev.(EnumEvaluator)
	if !ok {
		return
	}
	up := strings.ToUpper(name)
	target := "DOUBLE" // a JSON column argument's 3156 (jsonColumnNumber)
	switch {
	case up == "INTDIV":
		target = "DECIMAL"
	case len(enumNumberArgs[up]) > 0:
		target = "INTEGER"
	}
	convert := func(i int) {
		if i < len(args) && i < len(exprs) {
			if v, ok := ee.EnumOrdinal(exprs[i], args[i]); ok {
				args[i] = v
			} else {
				args[i] = jsonColumnNumber(ev, exprs[i], args[i], target) // ABS(j) of true is 1
			}
		}
	}
	if hexNumberFunctions[up] || up == "FORMAT" {
		n := len(args)
		if up == "FORMAT" && n > 2 {
			n = 2 // FORMAT's locale stays text
		}
		for i := 0; i < n; i++ {
			convert(i)
		}
		return
	}
	if up == "FIELD" && fieldComparesNumbers(args) {
		// FIELD compares as numbers once an argument is one, and an
		// ENUM then is its position (FIELD(status, 2)).
		for i := range args {
			convert(i)
		}
		return
	}
	for _, i := range enumNumberArgs[up] {
		convert(i)
	}
}

// fieldComparesNumbers reports whether an argument of FIELD is a number.
func fieldComparesNumbers(args []interface{}) bool {
	for _, a := range args {
		switch a.(type) {
		case int64, int, float64, uint64, Decimal:
			return true
		}
	}
	return false
}

// jsonListItem reports whether an IN list has an item the syntax shows is
// JSON (an extraction, a JSON function, CAST AS JSON).
func jsonListItem(list []Expression) bool {
	for _, item := range list {
		if jsonOperandKind(item) != 0 {
			return true
		}
	}
	return false
}

// jsonColumnListItem reports whether an IN list has a JSON column item.
func jsonColumnListItem(ev Evaluator, list []Expression) bool {
	for _, item := range list {
		if jsonColumnKind(ev, item) != 0 {
			return true
		}
	}
	return false
}

// unquoteExtract evaluates JSON_UNQUOTE(JSON_EXTRACT(doc, path)) as
// doc->>path, so a number keeps its JSON text (5000.00 of a DECIMAL
// embedded with its scale; it was 5000). ok is false for other shapes.
func (e *FunctionCall) unquoteExtract(ev Evaluator) (interface{}, bool, error) {
	if len(e.Args) != 1 || !strings.EqualFold(e.Name, "JSON_UNQUOTE") {
		return nil, false, nil
	}
	inner, isCall := e.Args[0].(*FunctionCall)
	if !isCall || len(inner.Args) != 2 || !strings.EqualFold(inner.Name, "JSON_EXTRACT") {
		return nil, false, nil
	}
	path, isLit := inner.Args[1].(*StringLiteral)
	if !isLit {
		return nil, false, nil
	}
	doc, err := inner.Args[0].Evaluate(ev)
	if err != nil {
		return nil, true, err
	}
	switch doc.(type) {
	case string, JSONText:
	default:
		return nil, false, nil // other shapes keep the generic path
	}
	v, err := ev.EvalJSONPath(doc, path.Value, true)
	return v, true, err
}

// hexNumberFunctions read hex and bit literal arguments as their numbers,
// as MySQL's numeric functions do: SQRT(0x10) is 4, ROUND(0x41) 65.
var hexNumberFunctions = map[string]bool{
	"ABS": true, "ROUND": true, "FLOOR": true, "CEIL": true, "CEILING": true,
	"TRUNCATE": true, "SIGN": true, "SQRT": true, "POW": true, "POWER": true,
	"MOD": true, "EXP": true, "LN": true, "LOG": true, "LOG2": true,
	"LOG10": true, "SIN": true, "COS": true, "TAN": true, "ASIN": true,
	"ACOS": true, "ATAN": true, "ATAN2": true, "COT": true, "DEGREES": true,
	"RADIANS": true, "INTDIV": true, "CHAR": true, "CHAR_UTF8": true, "BIT_COUNT": true, "SEC_TO_TIME": true,
	"FORMAT": true, // FORMAT(0x616263, 0) is 6,382,179
}

// roundTemporalFormat rounds FORMAT's DATE/DATETIME/TIME argument (temporal),
// read as its number, half to even at d decimals: MySQL reads it as a DOUBLE
// (FORMAT(TIME('10:00:00.5'), 0) is 100,000; it was rounded half up).
func roundTemporalFormat(temporal bool, v, d interface{}) (interface{}, bool) {
	if !temporal {
		return nil, false
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case Decimal:
		var err error
		if f, err = strconv.ParseFloat(string(x), 64); err != nil {
			return nil, false
		}
	default:
		return nil, false
	}
	var digits int64
	switch n := d.(type) {
	case int64:
		digits = n
	case float64:
		digits = int64(n)
	default:
		return nil, false
	}
	if digits < 0 || digits > 15 {
		return f, true
	}
	pow := math.Pow(10, float64(digits))
	return math.RoundToEven(f*pow) / pow, true
}

// mixedExtremeText writes the number arguments of a GREATEST or LEAST
// that also has a string argument as their text, as MySQL compares and
// returns them then: a DECIMAL keeps its scale (LEAST(1.50, 0x41) is
// '1.50', it was '1.5'). It returns the positions of the numbers, nil
// when nothing mixes.
func mixedExtremeText(name string, exprs []Expression, args []interface{}, ev Evaluator) []bool {
	upper := strings.ToUpper(name)
	if (upper != "GREATEST" && upper != "LEAST") || len(exprs) != len(args) {
		return nil
	}
	text, number := false, false
	for _, a := range args {
		if _, ok := textArgument(a); ok {
			text = true
		} else if _, ok := a.([]byte); ok {
			text = true
		} else if NumberCompared(a) {
			number = true
		}
	}
	if !text || !number {
		return nil
	}
	numbers := make([]bool, len(args))
	for i, a := range args {
		if !NumberCompared(a) {
			continue
		}
		numbers[i] = true
		if t, ok := StringContextText(exprs[i], a, ev).(string); ok {
			args[i] = t
		}
	}
	return numbers
}

// jsonExtreme answers GREATEST/LEAST with a JSON argument: MySQL types
// JSON as a string there, so every argument is compared as text, a JSON
// one as its JSON text (LEAST(5, j->'$.k') of "v" is '"v"', GREATEST(2,
// j->'$.k') of 10 is 2).
func jsonExtreme(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	upper := strings.ToUpper(name)
	if (upper != "GREATEST" && upper != "LEAST") || len(args) < 2 || len(exprs) != len(args) {
		return nil, false
	}
	columns := jsonColumnsInUse(ev)
	isJSON := func(x Expression) bool {
		return jsonOperandKind(x) != 0 || columns && jsonColumnKind(ev, x) != 0
	}
	any := false
	for _, x := range exprs {
		if isJSON(x) {
			any = true
			break
		}
	}
	if !any {
		return nil, false
	}
	best, found := "", false
	for i, a := range args {
		if a == nil {
			return nil, true
		}
		var v interface{}
		if isJSON(exprs[i]) {
			v = JSONExtractionText(exprs[i], a)
			if n, isInt := v.(int64); isInt {
				v = strconv.FormatInt(n, 10)
			}
		} else {
			v = StringContextText(exprs[i], a, ev)
		}
		var text string
		switch x := v.(type) {
		case string:
			text = x
		case []byte:
			text = string(x)
		case JSONText:
			text = string(x)
		case bool:
			text = "0"
			if x {
				text = "1" // EXISTS (...), a predicate
			}
		default:
			text = fmt.Sprint(x)
		}
		if !found || upper == "GREATEST" && text > best || upper == "LEAST" && text < best {
			best, found = text, true
		}
	}
	return best, true
}

// doubleExtremeArguments reads the numbers of a GREATEST or LEAST with a
// DOUBLE argument as doubles, as MySQL compares and returns them then:
// GREATEST(9223372036854775807, 1e3) is 9.223372036854776e18.
func doubleExtremeArguments(e *FunctionCall, args []interface{}, ev Evaluator) {
	upper := strings.ToUpper(e.Name)
	if (upper != "GREATEST" && upper != "LEAST") || len(e.Args) != len(args) || !approximateExpr(e, ev, 0) {
		return
	}
	for _, a := range args {
		if a == nil {
			continue
		}
		switch a.(type) {
		case int64, uint64, float64, Decimal:
		default:
			return
		}
	}
	for i, a := range args {
		switch x := a.(type) {
		case int64:
			args[i] = float64(x)
		case uint64:
			args[i] = float64(x)
		case Decimal:
			if f, ok := x.Rat().Float64(); ok || f != 0 {
				args[i] = f
			}
		}
	}
}

// foldedExtreme answers GREATEST/LEAST of strings that compare
// case-insensitively (a _ci column, or literals under a _ci default
// collation) by their folded values, returning the argument as given:
// MySQL's LEAST('a', 'B') is 'a' under utf8mb4_0900_ai_ci. Other
// argument shapes go to the function as before.
// JSONArgumentChecker is implemented by evaluators that refuse the
// argument types MySQL's JSON functions do not take (the catalog's
// EvalContext: 3146, 3064, 3144), given each argument's expression and
// value; name is upper case.
type JSONArgumentChecker interface {
	CheckJSONArguments(name string, exprs []Expression, args []interface{}) error
}

func foldedExtreme(name string, exprs []Expression, args []interface{}, numbers []bool, ev Evaluator) (interface{}, bool) {
	upper := strings.ToUpper(name)
	if (upper != "GREATEST" && upper != "LEAST") || len(args) < 2 || len(exprs) != len(args) {
		return nil, false
	}
	if _, ok := ev.(CollationEvaluator); !ok {
		return nil, false
	}
	// Numbers among strings compare as their text under the strings'
	// collation, and the result is a string: LEAST('€', 0) is '€' under
	// utf8mb4_0900_ai_ci, where symbols sort before digits.
	var strs []Expression
	mixed := false
	for i, a := range args {
		if _, isString := textArgument(a); isString {
			if i < len(numbers) && numbers[i] {
				mixed = true // a number mixedExtremeText wrote as text
			} else {
				strs = append(strs, exprs[i])
			}
			continue
		}
		switch a.(type) {
		case int64, uint64, float64, Decimal:
			mixed = true
		default:
			return nil, false
		}
	}
	if len(strs) == 0 {
		return nil, false
	}
	var f Folder
	if mixed {
		for i := 0; i < len(strs) && f == nil; i++ {
			f = comparisonFold(ev, strs[i], strs[i])
		}
	} else {
		for i := 1; i < len(exprs) && f == nil; i++ {
			f = comparisonFold(ev, exprs[0], exprs[i])
		}
	}
	if f == nil {
		return nil, false
	}
	if mixed {
		texts := make([]interface{}, len(args))
		for i, a := range args {
			if _, isString := textArgument(a); isString {
				texts[i] = a
			} else {
				texts[i] = binaryCastText(StringContextText(exprs[i], a, ev))
			}
		}
		args = texts
	}
	best, bestKey := args[0], fmt.Sprint(f.Fold(args[0]))
	for _, a := range args[1:] {
		key := fmt.Sprint(f.Fold(a))
		// Equal values: GREATEST returns the last, LEAST the first, as
		// MySQL does (GREATEST('abc', 'ABC') is 'ABC' under a _ci collation).
		if (upper == "GREATEST" && key >= bestKey) || (upper == "LEAST" && key < bestKey) {
			best, bestKey = a, key
		}
	}
	return best, true
}

// regexpMatchTypeArg is the position of the match_type argument of
// MySQL's regular expression functions.
var regexpMatchTypeArg = map[string]int{
	"REGEXP_LIKE": 2, "REGEXP_INSTR": 5, "REGEXP_SUBSTR": 4, "REGEXP_REPLACE": 5,
}

// caseInsensitiveRegexp makes a regular expression match ignore case when
// its subject and pattern compare case-insensitively (a _ci column, or
// literals under a _ci default collation), as MySQL decides by collation
// (`name REGEXP '^ap'` matches 'Apple'). It matched case-sensitively
// always. A match_type with 'c' keeps it case-sensitive.
func caseInsensitiveRegexp(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	mt, ok := regexpMatchTypeArg[strings.ToUpper(name)]
	if !ok || len(exprs) < 2 || len(exprs) != len(args) {
		return
	}
	if mt < len(args) {
		if s, isString := textArgument(args[mt]); !isString || strings.Contains(s, "c") {
			return
		}
	}
	pattern, isString := textArgument(args[1])
	if !isString {
		return
	}
	if comparisonFold(ev, exprs[0], exprs[1]) == nil {
		return
	}
	args[1] = RegexpFoldPrefix + pattern
}

// RegexpFoldPrefix marks a pattern caseInsensitiveRegexp made
// case-insensitive: the catalog compiles it with ICU's case-insensitive
// flag, as MySQL does, so error positions still count from the
// pattern's start.
const RegexpFoldPrefix = "\x00(?i)"

// textArgument is an evaluated argument as text when it is a string.
func textArgument(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case fmt.Stringer:
		return x.String(), true
	}
	return "", false
}

// foldCollatedArguments folds the string arguments of the functions that
// compare strings under their arguments' collation in MySQL (INSTR,
// LOCATE, POSITION, FIELD, STRCMP, FIND_IN_SET) when the first argument
// and another compare case-insensitively, as `=` decides it
// (CollationEvaluator.ComparisonFold): INSTR(name, 'g') on a _ci column
// found no 'G'. REPLACE stays case-sensitive, as in MySQL.
func foldCollatedArguments(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	switch strings.ToUpper(name) {
	case "INSTR", "LOCATE", "POSITION", "FIELD", "STRCMP", "FIND_IN_SET":
	default:
		return
	}
	if len(exprs) < 2 || len(exprs) != len(args) {
		return
	}
	if strings.EqualFold(name, "FIELD") && fieldBinaryFirst(ev, exprs[0]) {
		return // FIELD(0x616263, s) compares bytes, whatever s's collation
	}
	var f Folder
	for i := 1; i < len(exprs) && f == nil; i++ {
		f = comparisonFold(ev, exprs[0], exprs[i])
	}
	if f == nil && strings.EqualFold(name, "FIELD") && fieldBinaryLiteralsOnly(ev, exprs) {
		// FIELD('ABC', 0x616263) is 1: the binary strings are converted
		// to the first argument's character set and compared under its
		// collation (FIELD(0x616263, 'ABC') stays binary, 0).
		f = comparisonFold(ev, exprs[0], exprs[0])
	}
	if f == nil {
		return
	}
	if strings.EqualFold(name, "FIELD") {
		for _, a := range args {
			if NumberCompared(a) {
				return // mixed arguments compare as doubles, unfolded
			}
		}
	}
	for i := range args {
		args[i] = f.Fold(args[i])
	}
}

// foldedNumberArguments turns the number arguments of INSTR, LOCATE,
// POSITION, STRCMP and FIND_IN_SET into their text when the strings
// compare folded, as MySQL converts them to the string's collation:
// folding left them numbers next to folded text (INSTR(s, 2) of '-2'
// counted the fold's bytes, STRCMP(s, -2) was -1).
func foldedNumberArguments(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	switch strings.ToUpper(name) {
	case "INSTR", "LOCATE", "POSITION", "STRCMP", "FIND_IN_SET":
	default:
		return
	}
	if len(exprs) < 2 || len(exprs) != len(args) || comparisonFold(ev, exprs[0], exprs[1]) == nil {
		return
	}
	for i := 0; i < 2; i++ {
		if !NumberCompared(args[i]) {
			continue
		}
		if t, ok := StringContextText(exprs[i], args[i], ev).(string); ok {
			args[i] = t
			continue
		}
		switch x := args[i].(type) {
		case int64:
			args[i] = strconv.FormatInt(x, 10)
		case uint64:
			args[i] = strconv.FormatUint(x, 10)
		case float64:
			args[i] = MySQLDoubleText(x)
		}
	}
}

// foldedLocate evaluates INSTR, LOCATE and POSITION when their strings
// compare folded, as MySQL's my_instr_mb does: the substring is compared,
// under the collation, with the stretch of the string of the same length
// in BYTES at each character. So LOCATE('G', 'cagri') is 3 but
// LOCATE('e', 'Émile') is 5 and LOCATE('ğ', 'cagri') 0 (the lengths in
// bytes differ), where folding both whole strings found 1 and 3. NULLs,
// non-strings and empty substrings take the plain path.
func foldedLocate(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	var hayIdx, needleIdx int
	switch strings.ToUpper(name) {
	case "INSTR":
		if len(args) != 2 {
			return nil, false
		}
		hayIdx, needleIdx = 0, 1
	case "LOCATE", "POSITION":
		if len(args) != 2 && len(args) != 3 {
			return nil, false
		}
		hayIdx, needleIdx = 1, 0
	default:
		return nil, false
	}
	if len(exprs) != len(args) {
		return nil, false
	}
	f := comparisonFold(ev, exprs[0], exprs[1])
	if be, ok := ev.(BinaryStringEvaluator); ok && be.IsBinaryString(exprs[needleIdx]) {
		// A binary substring is converted to the string's character set
		// and found under its collation (LOCATE(0x62, 'ABC') is 2); in a
		// binary string everything is bytes (LOCATE('b', 0x414243) is 0).
		if be.IsBinaryString(exprs[hayIdx]) {
			return nil, false
		}
		f = comparisonFold(ev, exprs[hayIdx], exprs[hayIdx])
	}
	if f == nil {
		return nil, false
	}
	text := func(v interface{}) (string, bool) {
		switch x := v.(type) {
		case string:
			return x, true
		case []byte:
			return string(x), true
		case fmt.Stringer: // scanned text (catalog.StringBox)
			return x.String(), true
		}
		return "", false
	}
	hay, hok := text(args[hayIdx])
	needle, nok := text(args[needleIdx])
	if !hok || !nok || needle == "" {
		return nil, false
	}
	start := int64(1)
	if len(args) == 3 {
		switch p := args[2].(type) {
		case int64:
			start = p
		case int:
			start = int64(p)
		default:
			return nil, false
		}
		if start < 1 {
			return int64(0), true
		}
	}
	want := fmt.Sprint(f.Fold(needle))
	pos := int64(0)
	for off := range hay {
		pos++
		if pos < start {
			continue
		}
		if off+len(needle) > len(hay) {
			break
		}
		if fmt.Sprint(f.Fold(hay[off:off+len(needle)])) == want {
			return pos, true
		}
	}
	return int64(0), true
}

// ColumnCoercibilityEvaluator gives a column's COERCIBILITY: 5 for a
// numeric or temporal column (DERIVATION_NUMERIC), 2 for the others.
type ColumnCoercibilityEvaluator interface {
	ColumnCoercibility(e Expression) (int64, bool)
}

// coercibility is MySQL's COERCIBILITY(x): 0 an explicit COLLATE, 2 a
// column, 3 a system constant (USER(), DATABASE(), VERSION()), 4 a string
// literal or expression, 5 a number, 6 NULL. The function was missing.
// A numeric or temporal column is 5 too (ColumnCoercibilityEvaluator).
func coercibility(e Expression, v interface{}, ev Evaluator) int64 {
	switch x := e.(type) {
	case *Identifier, *QualifiedIdentifier:
		if cc, ok := ev.(ColumnCoercibilityEvaluator); ok {
			if n, known := cc.ColumnCoercibility(e); known {
				return n
			}
		}
		switch v.(type) {
		case int64, float64, uint64, Decimal:
			return 5 // a derived column of numbers
		}
		return 2
	case *StringLiteral:
		if x.Session != "" {
			return 3 // DATABASE(), USER() substituted by the session
		}
	case *CastExpr:
		if IsCharCast(x) {
			return 2
		}
	case *FunctionCall:
		switch strings.ToUpper(x.Name) {
		case CollateFunction:
			return 0
		case "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "DATABASE", "SCHEMA", "VERSION":
			return 3
		case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE", "CURDATE", "CURRENT_DATE",
			"CURTIME", "CURRENT_TIME", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP",
			"SEC_TO_TIME", "MAKETIME", "MAKEDATE", "FROM_DAYS", "LAST_DAY", "TIMEDIFF", "STR_TO_DATE":
			return 5 // temporal values are numeric
		}
		if ConnectionCharsetFunction(x) {
			break // HEX(col): the connection's collation, coercible
		}
		for _, a := range x.Args {
			switch a.(type) {
			case *Identifier, *QualifiedIdentifier:
				return 2
			}
		}
	}
	switch v.(type) {
	case nil:
		return 6
	case int64, int, float64, uint64, Decimal, bool:
		return 5
	}
	return 4
}

// binaryCaseConversion keeps a binary string as it is under LOWER/UPPER
// (LCASE/UCASE), as MySQL does: case conversion applies to character
// strings only, so LOWER(0x41) is 'A' and UPPER(BINARY 'abc') 'abc' (both
// were converted). Binary strings are hex literals, BINARY expr and
// binary columns (BLOB, BINARY, VARBINARY).
func binaryCaseConversion(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	switch strings.ToUpper(name) {
	case "LOWER", "UPPER", "LCASE", "UCASE":
	default:
		return nil, false
	}
	if len(exprs) != 1 || len(args) != 1 || args[0] == nil {
		return nil, false
	}
	binary := false
	switch x := exprs[0].(type) {
	case *StringLiteral:
		binary = x.Hex
	case *FunctionCall:
		if strings.EqualFold(x.Name, CollateFunction) && len(x.Args) == 2 {
			if lit, ok := x.Args[1].(*StringLiteral); ok && strings.EqualFold(lit.Value, "binary") {
				binary = true
			}
		}
	case *Identifier, *QualifiedIdentifier:
		if be, ok := ev.(BinaryColumnEvaluator); ok {
			binary = be.IsBinaryStringColumn(x)
		}
	}
	if be, ok := ev.(BinaryStringEvaluator); ok && !binary {
		binary = be.IsBinaryString(exprs[0]) // UPPER(UNHEX('C3A9')) keeps its bytes
	}
	if !binary {
		return nil, false
	}
	return args[0], true
}

// StarExpr represents * in SELECT *
type StarExpr struct {
	Table string // optional table prefix
}

func (e *StarExpr) nodeType() string { return "StarExpr" }
func (e *StarExpr) expressionNode()  {}
func (e *StarExpr) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalStar(e.Table)
}

// JSONPathExpr represents a JSON path expression (column->>'path')
type JSONPathExpr struct {
	Column Expression
	Path   string
	AsText bool // ->> vs ->
}

func (e *JSONPathExpr) nodeType() string { return "JSONPathExpr" }
func (e *JSONPathExpr) expressionNode()  {}
func (e *JSONPathExpr) Evaluate(ev Evaluator) (interface{}, error) {
	val, err := e.Column.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	return ev.EvalJSONPath(val, e.Path, e.AsText)
}

// JSONContainsExpr represents a JSON contains expression (column @> value)
type JSONContainsExpr struct {
	Column Expression
	Value  Expression
}

func (e *JSONContainsExpr) nodeType() string { return "JSONContainsExpr" }
func (e *JSONContainsExpr) expressionNode()  {}
func (e *JSONContainsExpr) Evaluate(ev Evaluator) (interface{}, error) {
	jsonVal, err := e.Column.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	val, err := e.Value.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	ok, err := ev.EvalJSONContains(jsonVal, val)
	return ok, err
}

// PlaceholderExpr represents a ? placeholder
type PlaceholderExpr struct {
	Index int
}

func (e *PlaceholderExpr) nodeType() string { return "PlaceholderExpr" }
func (e *PlaceholderExpr) expressionNode()  {}
func (e *PlaceholderExpr) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalPlaceholder(e.Index)
}

// InExpr represents an IN expression
type InExpr struct {
	Expr     Expression
	List     []Expression
	Not      bool
	Subquery *SelectStmt // For IN (SELECT ...)
	// Compare and All describe a quantified comparison, expr Compare
	// ANY|ALL (Subquery); Compare is 0 for IN. = ANY is parsed as IN and
	// <> ALL as NOT IN.
	Compare TokenType
	All     bool
}

// FoldingInSubqueryEvaluator evaluates `x IN (SELECT ...)` under a
// case-insensitive collation: InSubqueryFold is the fold of x's or the
// subquery's column collation (nil: byte-wise), and EvalInSubqueryFolded
// then compares values folded by it.
type FoldingInSubqueryEvaluator interface {
	InSubqueryFold(left Expression, q *SelectStmt) Folder
	EvalInSubqueryFolded(val interface{}, q *SelectStmt, not bool, f Folder) (interface{}, error)
}

// QuantifiedEvaluator evaluates expr op ANY|ALL (subquery).
// RowSubqueryComparisonEvaluator evaluates row op (SELECT ...): the
// subquery must return at most one row of len(row) columns (no row: NULL).
type RowSubqueryComparisonEvaluator interface {
	EvalRowSubqueryComparison(row []interface{}, q *SelectStmt, op TokenType) (interface{}, error)
}

type QuantifiedEvaluator interface {
	EvalQuantifiedSubquery(val interface{}, q *SelectStmt, op TokenType, all bool) (interface{}, error)
}

func (e *InExpr) nodeType() string { return "InExpr" }
func (e *InExpr) expressionNode()  {}
func (e *InExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if row, ok := e.Expr.(*RowExpr); ok && e.Subquery != nil && e.Compare != 0 {
		// (a, b) op (SELECT x, y): a row comparison with the subquery's row.
		re, ok := ev.(RowSubqueryComparisonEvaluator)
		if !ok {
			return nil, fmt.Errorf("row value comparisons with subqueries are not supported here")
		}
		vals := make([]interface{}, len(row.Items))
		for i, item := range row.Items {
			v, err := item.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		return re.EvalRowSubqueryComparison(vals, e.Subquery, e.Compare)
	}
	if row, ok := e.Expr.(*RowExpr); ok && e.Subquery != nil && e.Compare == 0 {
		re, ok := ev.(RowInSubqueryEvaluator)
		if !ok {
			return nil, fmt.Errorf("row value IN subqueries are not supported here")
		}
		vals := make([]interface{}, len(row.Items))
		for i, item := range row.Items {
			v, err := item.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		return re.EvalRowInSubquery(vals, e.Subquery, e.Not)
	}
	if e.Subquery == nil && (hasHexBranch(e.Expr, 0) || hexNullIf(e.Expr)) {
		// IF(1, 0x41, '') IN (65) is 1: the chosen hex literal, compared
		// as a hex literal is (its number next to numbers).
		if x, changed, err := hexBranchOperand(ev, e.Expr); err != nil {
			return nil, err
		} else if changed {
			cp := *e
			cp.Expr = x
			return cp.Evaluate(ev)
		}
	}
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if e.Subquery == nil && len(e.List) <= 32 {
		// 0xE282 IN (CAST('a' AS CHAR)) is 3854, as the comparison is.
		lit := binaryLiteralShape(e.Expr)
		for _, item := range e.List {
			if !lit && !binaryLiteralShape(item) {
				continue
			}
			iv, err := item.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			if err := binaryLiteralConversionError(ev, e.Expr, item, val, iv); err != nil {
				return nil, err
			}
		}
	}
	if r, ok, err := textInDateColumnList(ev, e, val); ok || err != nil {
		return r, err
	}
	if r, ok, err := mixedExtremeInList(ev, e, val); ok || err != nil {
		return r, err
	}
	if e.Subquery == nil && (jsonOperandKind(e.Expr) != 0 || jsonColumnsInUse(ev) && (jsonColumnKind(ev, e.Expr) != 0 || jsonColumnListItem(ev, e.List)) || jsonListItem(e.List)) {
		// A JSON value IN (list): JSON equality with each item (a JSON
		// column's too: j IN (1, 'x') matches the JSON string "x"). A
		// JSON item compares as JSON too: 0 IN (j->'$.k') is false for
		// the JSON string "v", which as a string was the number 0.
		if val == nil {
			return nil, nil
		}
		sawNull := false
		for _, item := range e.List {
			iv, err := item.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			eq, ok := jsonComparison(ev, TokenEq, e.Expr, item, val, iv)
			if !ok {
				// Two items that are no JSON still compare as JSON
				// values, as MySQL compares every item of such a list:
				// 1 IN (j, TRUE) is false, TRUE being JSON true.
				// A DATE/DATETIME value is a JSON temporal value there:
				// d IN (j, '2024-02-29 10:00:00') does not match the
				// JSON string.
				eq, ok = jsonCompareKinds(TokenEq, 0, 0, jsonTemporalOperand(ev, e.Expr, val), jsonTemporalOperand(ev, item, iv))
			}
			if !ok {
				eq, err = ev.EvalBinaryExpr(val, iv, TokenEq)
				if err != nil {
					return nil, err
				}
			}
			switch b := eq.(type) {
			case nil:
				sawNull = true
			case bool:
				if b {
					return !e.Not, nil
				}
			}
		}
		if sawNull {
			return nil, nil
		}
		return e.Not, nil
	}
	if e.Subquery != nil && e.Compare != 0 {
		qe, ok := ev.(QuantifiedEvaluator)
		if !ok {
			return nil, fmt.Errorf("ANY/ALL subqueries are not supported here")
		}
		return qe.EvalQuantifiedSubquery(val, e.Subquery, e.Compare, e.All)
	}
	if e.Subquery != nil {
		if ce, ok := ev.(TemporalCastEvaluator); ok {
			// '2024-1-2' IN (SELECT d ...): a text compared with DATE or
			// DATETIME values is read as one, as in a comparison.
			sq := &SubqueryExpr{Query: e.Subquery}
			if kind, fsp, isTemporal := temporalComparisonKind(ev, sq, val); isTemporal {
				if conv := castTemporalText(ce, val, kind, fsp, castDateAsDatetime(ev, sq, e.Expr, val)); conv != val {
					return ev.EvalInSubquery(conv, e.Subquery, e.Not)
				}
			}
		}
		if fe, ok := ev.(FoldingInSubqueryEvaluator); ok {
			if f := fe.InSubqueryFold(e.Expr, e.Subquery); f != nil {
				return fe.EvalInSubqueryFolded(val, e.Subquery, e.Not, f)
			}
		}
		return ev.EvalInSubquery(val, e.Subquery, e.Not)
	}
	if r, ok, err := untypedDateList(ev, e, val); ok || err != nil {
		return r, err
	}
	if allNumberLiterals(e.List) {
		val = lobNumber(ev, e.Expr, val) // body IN (0, 1) over a TEXT column: quietly
	}
	enumVal := val // the ENUM's text, kept for a list mixing numbers and strings
	isEnum := false
	if ee, ok := ev.(EnumEvaluator); ok && len(e.List) > 0 {
		var ord interface{}
		if ord, isEnum = ee.EnumOrdinal(e.Expr, val); isEnum && allNumberLiterals(e.List) {
			val = ord // st IN (1, 3) compares an ENUM's position
		}
	}
	if len(e.List) >= MinInListSetItems {
		if le, ok := ev.(InListEvaluator); ok {
			if res, handled, err := le.EvalInList(e, val); handled || err != nil {
				return res, err
			}
		}
	}
	list := make([]interface{}, len(e.List))
	_, collated := ev.(CollationEvaluator)
	var fold Folder
	binaryItem := false
	for i, item := range e.List {
		v, err := item.Evaluate(ev)
		if err != nil {
			return nil, err
		}
		list[i] = v
		if h, ok := IsHexLiteral(item); ok && isNumericValue(val) {
			list[i] = h.HexNumber() // a hex literal compared with a number is its number
		}
		if isGoNumber(val) && v != nil && isColumnRef(item) {
			// 20240131000000 IN (d): a number compares with a temporal
			// column's number, as = d does.
			if te, ok := ev.(TemporalNumberEvaluator); ok {
				if n, ok := te.TemporalNumber(item, v); ok {
					list[i] = n
				}
			}
		}
		if collated && fold == nil {
			fold = comparisonFold(ev, e.Expr, item)
		}
		if be, ok := ev.(BinaryColumnEvaluator); ok && collated && isColumnRef(item) && be.IsBinaryStringColumn(item) {
			binaryItem = true // s IN (b, 'x'): the binary column decides the whole list
		}
	}
	if binaryItem {
		fold = nil
	}
	if cc, ok := ev.(ConstantComparandEvaluator); ok && !isEnum && isNumberValue(val) && allStringLiterals(e.List) {
		// MySQL converts a list of constant strings once, before reading
		// rows, each warning once (g IN ('x.5', 'y') warns for both, not
		// once per row reaching 'x.5'); a list mixing numbers compares
		// item by item, warning per row.
		for i, item := range e.List {
			if str, isStr := list[i].(string); isStr && literalConstant(item) {
				if v, ok := cc.ConstantComparand(item, str, e.Expr); ok {
					list[i] = v
				}
			}
		}
	}
	if res, ok, err := mixedInWithDateColumn(ev, e, val, list); ok || err != nil {
		return res, err
	}
	if tc, ok := ev.(TemporalComparisonEvaluator); ok && val != nil && isColumnRef(e.Expr) {
		list = temporalInList(tc, e.Expr, val, list, e.List)
	}
	if cast, ok := ev.(TemporalCastEvaluator); ok && val != nil {
		// DATE '2024-03-05' IN ('2024-3-5'): strings read as the cast's type.
		if kind, fsp, isTemporal := temporalCastKind(e.Expr); isTemporal {
			for i := range list {
				asDatetime := i < len(e.List) && castDateAsDatetime(ev, e.Expr, e.List[i], list[i])
				list[i] = castTemporalText(cast, list[i], kind, fsp, asDatetime)
			}
		}
	}
	if h, ok := IsHexLiteral(e.Expr); ok && allNumericValues(list) {
		val = h.HexNumber()
	} else if ok && val != nil {
		// A list mixing numbers and strings: the hex literal compares
		// with each number as its number and with each string as its
		// bytes (0x41 IN ('x', 0) is false, 0x41 IN (65, 'x') true).
		mixed := false
		for _, v := range list {
			if isNumericValue(v) {
				mixed = true
			}
		}
		if mixed {
			sawNull := false
			for _, v := range list {
				left := val
				if isNumericValue(v) {
					left = h.HexNumber()
				}
				eq, err := ev.EvalBinaryExpr(left, v, TokenEq)
				if err != nil {
					return nil, err
				}
				switch b := eq.(type) {
				case nil:
					sawNull = true
				case bool:
					if b {
						return !e.Not, nil
					}
				}
			}
			if sawNull {
				return nil, nil
			}
			return e.Not, nil
		}
	}
	if isEnum && !allNumberLiterals(e.List) {
		// Placeholders and expressions: an ENUM compares with each number
		// as its position and with each string as its text, as MySQL
		// compares every pair (cat IN (?, ?) with 'a' and 2 matched only
		// 'a').
		if res, ok := enumMixedIn(ev, e, enumVal, list, fold); ok {
			return res, nil
		}
	}
	if fold != nil && (NumberCompared(val) || temporalCompared(ev, e.Expr, val)) {
		fold = nil // a number or date compares with each item by its type
	}
	if fold != nil {
		if res, ok := foldedMixedIn(ev, val, list, fold, e.Not); ok {
			return res, nil
		}
		val = fold.Fold(val)
		for i := range list {
			list[i] = fold.Fold(list[i])
		}
	}
	return ev.EvalIn(val, list, e.Not)
}

// NumberCompared reports whether v is a number a comparison reads, so a
// text compared with it is read as a number: no collation applies, and a
// folded text would be read wrong ('-2' folds its '-' under the UCA
// collations).
func NumberCompared(v interface{}) bool {
	switch v.(type) {
	case Decimal:
		return true
	}
	return isGoNumber(v)
}

// temporalCompared reports an operand of a DATE, DATETIME, TIMESTAMP or
// TIME type (column, cast, typed literal or temporal expression): a text
// compared with it is read as a value of that type, so no collation
// applies (a folded '2024-01-02' is no date).
func temporalCompared(ev Evaluator, e Expression, v interface{}) bool {
	if _, _, ok := temporalCastKind(e); ok {
		return true
	}
	if tt, ok := ev.(TemporalTypeEvaluator); ok && e != nil {
		return tt.TemporalType(e, v) != ""
	}
	return false
}

// foldedMixedIn evaluates val IN list for a folding comparison whose list
// holds numbers: val is compared with them unfolded (as numbers) and with
// the other items folded, as MySQL compares each pair by its own type; ok
// is false when no item is a number.
func foldedMixedIn(ev Evaluator, val interface{}, list []interface{}, fold Folder, not bool) (interface{}, bool) {
	var nums, others []interface{}
	for _, v := range list {
		if NumberCompared(v) {
			nums = append(nums, v)
		} else {
			others = append(others, fold.Fold(v))
		}
	}
	if len(nums) == 0 {
		return nil, false
	}
	byNumber, err := ev.EvalIn(val, nums, false)
	if err != nil {
		return nil, false
	}
	var byText interface{} = false
	if len(others) > 0 {
		if byText, err = ev.EvalIn(fold.Fold(val), others, false); err != nil {
			return nil, false
		}
	}
	var out bool
	switch {
	case byNumber == true || byText == true:
		out = true
	case byNumber == nil || byText == nil:
		return nil, true
	}
	if not {
		return !out, true
	}
	return out, true
}

// enumMixedIn evaluates e (an ENUM column IN a list holding numbers) by
// comparing the ENUM's position with the numbers and its text with the
// other values; ok is false when no list value is a number.
func enumMixedIn(ev Evaluator, e *InExpr, text interface{}, list []interface{}, fold Folder) (interface{}, bool) {
	ee := ev.(EnumEvaluator)
	var nums, others []interface{}
	for _, v := range list {
		if isGoNumber(v) {
			nums = append(nums, v)
		} else {
			others = append(others, v)
		}
	}
	if len(nums) == 0 {
		return nil, false
	}
	ord, _ := ee.EnumOrdinal(e.Expr, text)
	match := func(v interface{}, items []interface{}) (interface{}, bool) {
		if len(items) == 0 {
			return false, true
		}
		if fold != nil {
			v = fold.Fold(v)
			items = append([]interface{}(nil), items...)
			for i := range items {
				items[i] = fold.Fold(items[i])
			}
		}
		r, err := ev.EvalIn(v, items, false)
		return r, err == nil
	}
	byPos, ok1 := match(ord, nums)
	byText, ok2 := match(text, others)
	if !ok1 || !ok2 {
		return nil, false
	}
	var out interface{}
	switch {
	case byPos == true || byText == true:
		out = true
	case byPos == nil || byText == nil:
		return nil, true // no match, but a NULL compared: NULL either way
	default:
		out = false
	}
	if e.Not {
		return !out.(bool), true
	}
	return out, true
}

// BetweenExpr represents a BETWEEN expression
type BetweenExpr struct {
	Expr  Expression
	Lower Expression
	Upper Expression
	Not   bool
}

func (e *BetweenExpr) nodeType() string { return "BetweenExpr" }
func (e *BetweenExpr) expressionNode()  {}
func (e *BetweenExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if hasHexBranch(e.Expr, 0) || hexNullIf(e.Expr) {
		// IF(1, 0x41, '') BETWEEN 60 AND 70 is 1, as IN is.
		if x, changed, err := hexBranchOperand(ev, e.Expr); err != nil {
			return nil, err
		} else if changed {
			cp := *e
			cp.Expr = x
			return cp.Evaluate(ev)
		}
	}
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil // MySQL reads no bound of a NULL value
	}
	lower, err := e.Lower.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	upper, err := e.Upper.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if binaryLiteralShape(e.Expr) || binaryLiteralShape(e.Lower) || binaryLiteralShape(e.Upper) {
		// 0xE282 BETWEEN CAST('a' AS CHAR) AND 'z' is 3854.
		if err := binaryLiteralConversionError(ev, e.Expr, e.Lower, val, lower); err != nil {
			return nil, err
		}
		if err := binaryLiteralConversionError(ev, e.Expr, e.Upper, val, upper); err != nil {
			return nil, err
		}
	}
	val, lower, upper = numericHexBetween(e, val, lower, upper)
	if isGoNumber(lower) || isGoNumber(upper) {
		// GREATEST(2.5, d) BETWEEN 1 AND '2024-01-31' compares numbers:
		// the function's DOUBLE, 20240131000000.
		if n, ok := mixedExtremeNumber(ev, e.Expr, val); ok {
			val = n
		}
	}
	if isNumberValue(lower) && isNumberValue(upper) {
		val = lobNumber(ev, e.Expr, val) // a TEXT column BETWEEN numbers: quietly
	}
	if ee, ok := ev.(EnumEvaluator); ok && isGoNumber(lower) && isGoNumber(upper) {
		// e BETWEEN 2 AND 3 compares the ENUM's position, as e = 2 does.
		if v, ok := ee.EnumOrdinal(e.Expr, val); ok {
			val = v
		}
	}
	if v, l, u, ok := dateColumnBetweenNumbers(ev, e, val, lower, upper); ok {
		return ev.EvalBetween(v, l, u, e.Not)
	}
	if v, l, u, ok := textBetweenDateColumns(ev, e, val, lower, upper); ok {
		return ev.EvalBetween(v, l, u, e.Not)
	}
	if tc, ok := ev.(TemporalComparisonEvaluator); ok && isColumnRef(e.Expr) && val != nil {
		// d BETWEEN 20240101 AND 20240201 reads the bounds as dates.
		// An integer bound that names no date is the zero date in MySQL's
		// BETWEEN (a comparison operator, or a fractional bound, reads the
		// column as its number instead): t BETWEEN 4294967295 AND '2024-12-31' holds, t BETWEEN
		// '2023-01-01' AND 99999999999999 does not.
		if v, l, ok := temporalBound(tc, e.Expr, val, lower, e.Lower); ok {
			lower = l
			if _, integer := lower.(int64); integer && !sameComparand(v, val) {
				lower = zeroDatetimeText
			}
		}
		if v, u, ok := temporalBound(tc, e.Expr, val, upper, e.Upper); ok {
			upper = u
			if _, integer := upper.(int64); integer && !sameComparand(v, val) {
				upper = zeroDatetimeText
			}
		}
		// A text bound that names no date is the zero date too, next to
		// a DATE/DATETIME/TIMESTAMP column: t BETWEEN 'a' AND '2024-12-31'
		// holds, t BETWEEN 0 AND 'b' does not (as strings they compared
		// the other way).
		if tt, ok := ev.(TemporalTypeEvaluator); ok {
			if typ := tt.TemporalType(e.Expr, val); typ == "DATE" || typ == "DATETIME" || typ == "TIMESTAMP" {
				lower, upper = noDateBound(ev, lower), noDateBound(ev, upper)
			}
		}
	}
	if st, ok := ev.(StaticTemporalEvaluator); ok && !isColumnRef(e.Expr) && val != nil {
		// CAST(x AS DATE), CURDATE(), NOW() BETWEEN 'zz' AND ...: a text
		// bound that names no date is the zero date, as next to a column.
		if typ := st.StaticTemporalType(e.Expr); typ == "DATE" || typ == "DATETIME" {
			lower, upper = noDateBound(ev, lower), noDateBound(ev, upper)
		}
	}
	if cast, ok := ev.(TemporalCastEvaluator); ok {
		// '2024-3-5' BETWEEN DATE '2024-01-01' AND ...: the string is read
		// as a value of the bounds' type (and bounds as the value's).
		if kind, fsp, isTemporal := temporalCastKind(e.Lower); isTemporal {
			val = castTemporalText(cast, val, kind, fsp, castDateAsDatetime(ev, e.Lower, e.Expr, val))
		} else if kind, fsp, isTemporal := temporalCastKind(e.Upper); isTemporal {
			val = castTemporalText(cast, val, kind, fsp, castDateAsDatetime(ev, e.Upper, e.Expr, val))
		}
		if kind, fsp, isTemporal := temporalCastKind(e.Expr); isTemporal {
			lower = castTemporalText(cast, lower, kind, fsp, castDateAsDatetime(ev, e.Expr, e.Lower, lower))
			upper = castTemporalText(cast, upper, kind, fsp, castDateAsDatetime(ev, e.Expr, e.Upper, upper))
		}
	}
	val, lower, upper = betweenExtractionTexts(e, val, lower, upper)
	f := comparisonFold(ev, e.Expr, e.Lower)
	if f == nil {
		f = comparisonFold(ev, e.Expr, e.Upper)
	}
	if bc, ok := ev.(BinaryCollationColumnEvaluator); ok && f != nil && !explicitCollationOperand(e.Expr) && !explicitCollationOperand(e.Lower) && !explicitCollationOperand(e.Upper) &&
		(bc.DeclaredBinaryColumn(e.Expr) || bc.DeclaredBinaryColumn(e.Lower) || bc.DeclaredBinaryColumn(e.Upper)) {
		// MySQL aggregates the three operands' collations: a binary
		// column (utf8mb4_bin, JSON) among them wins over a folding one,
		// so s BETWEEN j AND '~' compares bytes.
		f = nil
	}
	if f != nil && !NumberCompared(val) && !NumberCompared(lower) && !NumberCompared(upper) &&
		!temporalCompared(ev, e.Expr, val) && !temporalCompared(ev, e.Lower, lower) && !temporalCompared(ev, e.Upper, upper) {
		val, lower, upper = f.Fold(val), f.Fold(lower), f.Fold(upper)
	}
	if ne, ok := ev.(NumericOperandEvaluator); ok && (numericTyped(e.Expr, ev) || numericTyped(e.Lower, ev) || numericTyped(e.Upper, ev)) &&
		!temporalTyped(ev, e.Expr, val) && !temporalTyped(ev, e.Lower, lower) && !temporalTyped(ev, e.Upper, upper) {
		// MySQL picks BETWEEN's comparison type from the operands' types,
		// not their values: next to an INT column that is NULL in this
		// row, '2024-01-31' BETWEEN a AND 'abc' still compares numbers.
		num := func(x Expression, v interface{}) interface{} {
			if h, ok := IsHexLiteral(x); ok && v != nil {
				return h.HexNumber() // 0x41 is 65 here
			}
			return ne.NumericOperand(v)
		}
		val, lower, upper = num(e.Expr, val), num(e.Lower, lower), num(e.Upper, upper)
	}
	return ev.EvalBetween(val, lower, upper, e.Not)
}

// dateColumnBetweenNumbers compares a DATE/DATETIME/TIMESTAMP column
// BETWEEN bounds as numbers when no bound converts to the column's type
// and they are not all strings, as MySQL's Item_func_between does: it
// compares as dates only when convert_constant_item stored a constant
// bound in the column, else by the aggregated type, a double (d BETWEEN 0
// AND 99999999999999 and d BETWEEN b AND 9223372036854775807 hold, d
// BETWEEN 20230101 AND 99999999999999 does not).
func dateColumnBetweenNumbers(ev Evaluator, e *BetweenExpr, val, lower, upper interface{}) (interface{}, interface{}, interface{}, bool) {
	if val == nil || !isColumnRef(e.Expr) || isTextValue(lower) && isTextValue(upper) {
		return nil, nil, nil, false
	}
	tt, ok1 := ev.(TemporalTypeEvaluator)
	te, ok2 := ev.(TemporalNumberEvaluator)
	ne, ok3 := ev.(NumericOperandEvaluator)
	tc, ok4 := ev.(TemporalComparisonEvaluator)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return nil, nil, nil, false
	}
	if typ := tt.TemporalType(e.Expr, val); typ != "DATE" && typ != "DATETIME" && typ != "TIMESTAMP" {
		return nil, nil, nil, false
	}
	converts := func(x Expression, v interface{}) bool {
		if v == nil || !constantOperand(x) {
			return false // another column, even a DATE one: a double
		}
		if temporalTyped(ev, x, v) {
			return true // CURDATE(), CAST(... AS DATE)
		}
		if _, isHex := IsHexLiteral(x); isHex {
			return true // left to the hex rules
		}
		if isTextValue(v) {
			cast, ok := ev.(TemporalCastEvaluator)
			if !ok {
				return true
			}
			d, err := cast.EvalTemporalCast(v, "DATETIME", 6)
			return err != nil || d != nil
		}
		if f, isNum := plainFloat(v); isNum && f == 0 {
			return false // 0 is never stored as a date here
		}
		col, _, ok := temporalBound(tc, e.Expr, val, v, x)
		return !ok || sameComparand(col, val)
	}
	if converts(e.Lower, lower) || converts(e.Upper, upper) {
		return nil, nil, nil, false
	}
	n, ok := te.TemporalNumber(e.Expr, val)
	if !ok {
		return nil, nil, nil, false
	}
	return n, ne.NumericOperand(lower), ne.NumericOperand(upper), true
}

// betweenExtractionTexts reads JSON extractions as their JSON text when
// every other operand is text: BETWEEN compares strings, not JSON, so
// '"v"' BETWEEN 'a' AND 'z' is false and 'w' BETWEEN j->'$.k' AND 'z'
// holds for the number 1.
func betweenExtractionTexts(e *BetweenExpr, val, lower, upper interface{}) (interface{}, interface{}, interface{}) {
	exprs := [3]Expression{e.Expr, e.Lower, e.Upper}
	vals := [3]interface{}{val, lower, upper}
	extraction := false
	for i, x := range exprs {
		if jsonOperandKind(x) == 2 {
			extraction = true
		} else if vals[i] != nil && !isTextValue(vals[i]) {
			return val, lower, upper
		}
	}
	if !extraction {
		return val, lower, upper
	}
	for i, x := range exprs {
		if jsonOperandKind(x) != 2 {
			continue
		}
		switch n := vals[i].(type) {
		case int64:
			vals[i] = strconv.FormatInt(n, 10)
		case int:
			vals[i] = strconv.Itoa(n)
		default:
			vals[i] = JSONExtractionText(x, n)
		}
	}
	return vals[0], vals[1], vals[2]
}

// BinaryCollationColumnEvaluator reports a column of a binary collation
// (utf8mb4_bin) or a JSON column, which wins a collation aggregation over
// a folding column.
type BinaryCollationColumnEvaluator interface {
	DeclaredBinaryColumn(e Expression) bool
}

// explicitCollationOperand reports an operand naming its collation
// (x COLLATE c, BINARY x), which decides an aggregation by itself.
func explicitCollationOperand(e Expression) bool {
	fc, ok := e.(*FunctionCall)
	return ok && strings.EqualFold(fc.Name, CollateFunction)
}

// mixedInWithDateColumn is a string IN a list mixing numbers with a
// DATE/DATETIME/TIMESTAMP column: MySQL compares each pair by its own
// types there, and a string with a temporal column's value as strings
// ('2024-01-31' IN (d, 1) is false for d = '2024-01-31 00:00:00', which
// '2024-01-31' IN (d) and = d match).
func mixedInWithDateColumn(ev Evaluator, e *InExpr, val interface{}, list []interface{}) (interface{}, bool, error) {
	if val == nil || !isTextValue(val) || len(list) != len(e.List) {
		return nil, false, nil
	}
	if _, hex := IsHexLiteral(e.Expr); hex || temporalTyped(ev, e.Expr, val) {
		return nil, false, nil
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return nil, false, nil
	}
	dateColumn := func(x Expression) bool {
		if !isColumnRef(x) {
			return false
		}
		typ := tt.TemporalType(x, "")
		return typ == "DATE" || typ == "DATETIME" || typ == "TIMESTAMP"
	}
	number, date := false, false
	for i, item := range e.List {
		if dateColumn(item) {
			date = true
		} else if isNumericValue(list[i]) {
			number = true
		}
	}
	if !number || !date {
		return nil, false, nil
	}
	left, _ := textArgument(val)
	sawNull := false
	for i, item := range e.List {
		v := list[i]
		if v == nil {
			sawNull = true
			continue
		}
		var eq interface{}
		if dateColumn(item) {
			right, _ := textArgument(v)
			eq = left == right
		} else {
			var err error
			eq, err = ev.EvalBinaryExpr(val, v, TokenEq)
			if err != nil {
				return nil, true, err
			}
		}
		switch b := eq.(type) {
		case nil:
			sawNull = true
		case bool:
			if b {
				return !e.Not, true, nil
			}
		}
	}
	if sawNull {
		return nil, true, nil
	}
	return e.Not, true, nil
}

// textInDateColumnList is a character column IN a list holding a
// DATE/DATETIME/TIMESTAMP column and otherwise strings or NULL: MySQL
// compares the whole list as date-times, text naming no date being the
// zero date, so s IN (d, 'x') holds for s = 'abc' ('abc' and 'x' both
// read as the zero date).
func textInDateColumnList(ev Evaluator, e *InExpr, val interface{}) (interface{}, bool, error) {
	if e.Subquery != nil || e.Compare != 0 || len(e.List) == 0 || !characterColumn(e.Expr, ev) || jsonColumnKind(ev, e.Expr) != 0 {
		return nil, false, nil
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	cast, ok2 := ev.(TemporalCastEvaluator)
	if !ok || !ok2 {
		return nil, false, nil
	}
	dateColumn := func(x Expression) bool {
		if !isColumnRef(x) {
			return false
		}
		typ := tt.TemporalType(x, "")
		return typ == "DATE" || typ == "DATETIME" || typ == "TIMESTAMP"
	}
	sawDate := false
	for _, item := range e.List {
		switch {
		case dateColumn(item):
			sawDate = true
		case characterColumn(item, ev) && jsonColumnKind(ev, item) == 0:
		default:
			switch item.(type) {
			case *StringLiteral, *NullLiteral:
			default:
				return nil, false, nil
			}
		}
	}
	if !sawDate {
		return nil, false, nil
	}
	if val == nil {
		return nil, true, nil
	}
	asDatetime := func(v interface{}) interface{} {
		if !isTextValue(v) {
			return v
		}
		d, err := cast.EvalTemporalCast(v, "DATETIME", 6)
		if err != nil {
			return v
		}
		if d == nil {
			return zeroDatetimeText
		}
		return d
	}
	left := asDatetime(val)
	sawNull := false
	for _, item := range e.List {
		iv, err := item.Evaluate(ev)
		if err != nil {
			return nil, true, err
		}
		if iv == nil {
			sawNull = true
			continue
		}
		if !dateColumn(item) {
			iv = asDatetime(iv)
		}
		eq, err := ev.EvalBinaryExpr(left, iv, TokenEq)
		if err != nil {
			return nil, true, err
		}
		if b, isBool := eq.(bool); isBool && b {
			return !e.Not, true, nil
		}
	}
	if sawNull {
		return nil, true, nil
	}
	return e.Not, true, nil
}

// textBetweenDateColumns compares a text value BETWEEN bounds of which
// one is a DATE/DATETIME/TIMESTAMP column and the other text, NULL or
// such a column as date-times, as MySQL's aggregated DATETIME type does:
// text that names no date is the zero date ('abc' BETWEEN d AND
// '9999-12-31' holds; as strings it did not).
func textBetweenDateColumns(ev Evaluator, e *BetweenExpr, val, lower, upper interface{}) (interface{}, interface{}, interface{}, bool) {
	if !isTextValue(val) || temporalTyped(ev, e.Expr, val) {
		return nil, nil, nil, false
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	cast, ok2 := ev.(TemporalCastEvaluator)
	if !ok || !ok2 {
		return nil, nil, nil, false
	}
	dateColumn := func(x Expression, v interface{}) bool {
		if !isColumnRef(x) {
			return false
		}
		if v == nil {
			v = "" // a NULL row still has its column's type
		}
		typ := tt.TemporalType(x, v)
		return typ == "DATE" || typ == "DATETIME" || typ == "TIMESTAMP"
	}
	lc, uc := dateColumn(e.Lower, lower), dateColumn(e.Upper, upper)
	if !lc && !uc {
		return nil, nil, nil, false
	}
	other := func(isCol bool, x Expression, v interface{}) bool {
		return isCol || v == nil || isTextValue(v) && !temporalTyped(ev, x, v)
	}
	if !other(lc, e.Lower, lower) || !other(uc, e.Upper, upper) {
		return nil, nil, nil, false
	}
	asDatetime := func(v interface{}) interface{} {
		if !isTextValue(v) {
			return v
		}
		d, err := cast.EvalTemporalCast(v, "DATETIME", 6)
		if err != nil {
			return v
		}
		if d == nil {
			return zeroDatetimeText
		}
		return d
	}
	if !lc {
		lower = asDatetime(lower)
	}
	if !uc {
		upper = asDatetime(upper)
	}
	return asDatetime(val), lower, upper, true
}

// sameComparand reports whether a comparison kept the column value as it
// was read (TemporalComparand reads it as its number next to a number
// that names no date).
func sameComparand(a, b interface{}) bool {
	if reflect.TypeOf(a) != reflect.TypeOf(b) {
		return false
	}
	switch x := a.(type) {
	case string:
		return x == b.(string)
	case int64:
		return x == b.(int64)
	case float64:
		return x == b.(float64)
	}
	return true
}

// noDateBound is the zero date-time for a text BETWEEN bound that names
// no date-time, else the bound.
func noDateBound(ev Evaluator, bound interface{}) interface{} {
	if !isTextValue(bound) {
		return bound
	}
	cast, ok := ev.(TemporalCastEvaluator)
	if !ok {
		return bound
	}
	if v, err := cast.EvalTemporalCast(bound, "DATETIME", 6); err == nil && v == nil {
		return zeroDatetimeText
	}
	return bound
}

// StaticTemporalEvaluator is implemented by evaluators that know the
// DATE or DATETIME type MySQL gives an expression that is not a column
// (CAST(x AS DATE), CURDATE(), NOW(), ...): "" for other expressions.
type StaticTemporalEvaluator interface {
	StaticTemporalType(e Expression) string
}

// zeroDatetimeText is the zero date-time a BETWEEN bound that names no
// date becomes.
const zeroDatetimeText = "0000-00-00 00:00:00"

// NumericOperandEvaluator converts a value compared as a number (a
// string to its leading number).
type NumericOperandEvaluator interface {
	NumericOperand(v interface{}) interface{}
}

// temporalTyped reports a DATE/DATETIME/TIMESTAMP/TIME operand, whose
// BETWEEN compares as a temporal value (bounds converted to it).
func temporalTyped(ev Evaluator, e Expression, v interface{}) bool {
	te, ok := ev.(TemporalTypeEvaluator)
	return ok && te.TemporalType(e, v) != ""
}

// numericTyped reports an expression of a numeric type: a number literal,
// an integer or DECIMAL column, COUNT.
func numericTyped(e Expression, ev Evaluator) bool {
	if n, ok := e.(*NumberLiteral); ok {
		return n.Raw == "" || !strings.HasPrefix(strings.ToLower(n.Raw), "0x")
	}
	if _, hex := IsHexLiteral(e); hex {
		return false // a binary string next to text: 0x41 BETWEEN 'A' AND 'B'
	}
	if integerOperand(e, ev) {
		return true
	}
	_, ok := decimalScaleOf(e, ev)
	return ok
}

func isNumericValue(v interface{}) bool {
	switch v.(type) {
	case int64, float64, int, bool:
		return true
	}
	return false
}

// allNumericValues reports whether every non-NULL value is a number (and
// at least one is).
func allNumericValues(vals []interface{}) bool {
	seen := false
	for _, v := range vals {
		if v == nil {
			continue
		}
		if !isNumericValue(v) {
			return false
		}
		seen = true
	}
	return seen
}

// numericHexBetween reads hex literal operands of BETWEEN as numbers when
// another operand is a number, as MySQL compares them: 0x41 BETWEEN 1 AND
// 100 is true.
func numericHexBetween(e *BetweenExpr, val, lower, upper interface{}) (interface{}, interface{}, interface{}) {
	exprs := [3]Expression{e.Expr, e.Lower, e.Upper}
	vals := [3]interface{}{val, lower, upper}
	hex, numeric := false, false
	for i, x := range exprs {
		if _, ok := IsHexLiteral(x); ok {
			hex = true
			continue
		}
		if isNumericValue(vals[i]) {
			numeric = true
		}
	}
	if !hex || !numeric {
		return val, lower, upper
	}
	for i, x := range exprs {
		if h, ok := IsHexLiteral(x); ok {
			vals[i] = h.HexNumber()
		}
	}
	return vals[0], vals[1], vals[2]
}

// LikeExpr represents a LIKE expression
type LikeExpr struct {
	Expr    Expression
	Pattern Expression
	Not     bool
	Escape  Expression // Optional ESCAPE character
}

func (e *LikeExpr) nodeType() string { return "LikeExpr" }
func (e *LikeExpr) expressionNode()  {}
func (e *LikeExpr) Evaluate(ev Evaluator) (interface{}, error) {
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil // MySQL reads no pattern for a NULL value
	}
	pattern, err := e.Pattern.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if binaryLiteralShape(e.Expr) || binaryLiteralShape(e.Pattern) {
		// 0xFF LIKE CAST('a' AS CHAR) is 3854, as the comparison is.
		if err := binaryLiteralConversionError(ev, e.Expr, e.Pattern, val, pattern); err != nil {
			return nil, err
		}
	}
	var escape interface{}
	if e.Escape != nil {
		escape, err = e.Escape.Evaluate(ev)
		if err != nil {
			return nil, err
		}
	}
	// A DECIMAL matches as its text with the scale (amt LIKE '%.50').
	val = StringContextText(e.Expr, val, ev)
	pattern = StringContextText(e.Pattern, pattern, ev) // 1 LIKE 1.0000 is 0
	if escape != nil {
		escape = StringContextText(e.Escape, escape, ev)
	}
	if be, ok := ev.(BinaryStringEvaluator); ok && (be.IsBinaryString(e.Expr) || be.IsBinaryString(e.Pattern) && !columnBeatsBinaryLiteral(ev, e.Expr, e.Pattern)) {
		// A binary operand matches bytes: BINARY 'ß' LIKE '_' is 0 (two
		// bytes), as MySQL compares under the binary collation.
		val, pattern = byteRunes(val), byteRunes(pattern)
		if escape != nil {
			escape = byteRunes(escape)
		}
		return ev.EvalLike(val, pattern, escape, e.Not)
	}
	if f := comparisonFold(ev, e.Expr, e.Pattern); f != nil {
		val, pattern = f.FoldLike(val), f.FoldLike(pattern)
	}
	return ev.EvalLike(val, pattern, escape, e.Not)
}

// IsNullExpr represents an IS NULL expression
type IsNullExpr struct {
	Expr Expression
	Not  bool
}

func (e *IsNullExpr) nodeType() string { return "IsNullExpr" }
func (e *IsNullExpr) expressionNode()  {}
func (e *IsNullExpr) Evaluate(ev Evaluator) (interface{}, error) {
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	ok, err := ev.EvalIsNull(val, e.Not)
	return ok, err
}

// CastExpr represents a CAST expression
type CastExpr struct {
	Expr     Expression
	DataType TokenType
	// TypeName is the target type as written (SIGNED, UNSIGNED, DECIMAL,
	// CHAR, ...), Length and Scale its parameters, -1 when absent:
	// CAST(x AS DECIMAL(10, 2)) has Length 10 and Scale 2.
	TypeName string
	Length   int
	Scale    int
	// Array: CAST(expr AS type ARRAY), the key part of a multi-valued
	// index: the JSON array's elements cast to type (a scalar is a
	// one-element array).
	Array bool
	// ItemName is the select item name of a CAST that is a whole select
	// item (its alias or text), which MySQL's 1264 for a clamped DECIMAL
	// names; "" elsewhere.
	ItemName string
	// KeepJSON: CAST(text AS JSON) of a document the engine produced (a
	// JSON aggregate's result substituted into its expression), kept as
	// written: its numbers keep their DECIMAL scale, which parsing the
	// text as JSON input would turn into doubles. Never parsed.
	KeepJSON bool
	// Charset is the character set CAST AS CHAR names (CHARACTER SET cs,
	// CHARSET cs, ASCII, UNICODE), lower case; "" when none. The value
	// then has the set's default collation (utf8mb4_0900_ai_ci), not the
	// connection's. Using: written CONVERT(x USING cs).
	Charset string
	Using   bool
}

func (e *CastExpr) nodeType() string { return "CastExpr" }
func (e *CastExpr) expressionNode()  {}
func (e *CastExpr) Evaluate(ev Evaluator) (interface{}, error) {
	if x, ok, err := e.castBranchOperand(ev); err != nil {
		return nil, err
	} else if ok {
		c := *e
		c.Expr = x
		e = &c
	}
	val, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	if e.Array {
		return e.evalArray(ev, val)
	}
	if e.KeepJSON {
		if s, ok := val.(string); ok {
			return JSONText(s), nil
		}
	}
	if e.DataType == TokenJSON && val != nil && !jsonTypedExpr(e.Expr, ev) {
		if t, ok := jsonGeometryValue(e.Expr, val, ev); ok {
			return JSONText(t), nil
		}
		if t, ok := jsonOpaqueValue(e.Expr, val, ev); ok {
			// CAST(binary AS JSON) is MySQL's opaque value, not parsed.
			if q, ok := MySQLJSONText(t); ok {
				return JSONText(q), nil
			}
		}
	}
	switch strings.ToUpper(e.TypeName) {
	case "BINARY":
		// CAST(x AS BINARY[(N)]) is x's bytes, cut to N bytes or padded
		// with 0x00 to N, as MySQL does (CAST(12 AS BINARY(4)) is
		// '12\0\0'; the value came back unchanged).
		if val == nil {
			return nil, nil
		}
		val = JSONExtractionText(e.Expr, StringContextText(e.Expr, val, ev))
		b := binaryCastText(val)
		if e.Length > 0 {
			if len(b) > e.Length {
				if cn, ok := ev.(ConversionNoter); ok {
					cn.NoteConversion(fmt.Errorf("Truncated incorrect BINARY(%d) value: '%s'", e.Length, b)) //nolint:staticcheck // MySQL's message (1292)
				}
				b = b[:e.Length]
			} else if len(b) < e.Length {
				b += strings.Repeat("\x00", e.Length-len(b))
			}
		}
		return b, nil
	case "CHAR", "VARCHAR", "TEXT", "NCHAR":
		val = StringContextText(e.Expr, val, ev) // CAST(price AS CHAR) is '1.500'
		// A JSON value is its JSON text: CAST(j->'$.a' AS CHAR) of an
		// array is '[1, 2]' (it was the Go form [1 2]), of a string '"s"'.
		val = JSONExtractionText(e.Expr, val)
		if val = e.checkCharsetCast(ev, val); val == nil {
			return nil, nil // bytes that are no UTF-8, in a strict session
		}
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		if te, ok := ev.(TemporalCastEvaluator); ok {
			if up := strings.ToUpper(e.TypeName); up != "TIME" && val != nil {
				// A TIME value is a time of today: CAST(time_col AS
				// DATETIME) is CURRENT_DATE plus it, as in MySQL.
				if tt, ok := ev.(TemporalTypeEvaluator); ok && tt.TemporalType(e.Expr, val) == "TIME" {
					if td, ok := ev.(TimeAsDatetimeEvaluator); ok {
						if dt, ok := td.TimeAsDatetime(val); ok {
							val = dt
						}
					}
				}
			} else if up == "TIME" && val != nil {
				// A DATE value is midnight: CAST(d AS TIME) is 00:00:00
				// (it was read as the number 20240131, 00:20:24).
				if tt, ok := ev.(TemporalTypeEvaluator); ok && tt.TemporalType(e.Expr, val) == "DATE" {
					val = "00:00:00"
				}
			}
			operand := e.Operand(val)
			out, err := te.EvalTemporalCast(operand, strings.ToUpper(e.TypeName), e.Length)
			if n, ok := ev.(TemporalCastNoter); ok && err == nil {
				n.NoteTemporalCast(operand, out, strings.ToUpper(e.TypeName))
			}
			return out, err
		}
	case "JSON":
		// A DATE, DATETIME, TIMESTAMP or TIME value is a JSON temporal
		// scalar, written as MySQL writes it: CAST(dt AS JSON) is
		// "2024-01-05 10:00:00.000000" (it was 3141, invalid JSON text).
		if tt, ok := ev.(TemporalTypeEvaluator); ok && val != nil {
			if tt.TemporalType(e.Expr, val) != "" {
				if text, ok := temporalJSONText(val); ok {
					return text, nil
				}
			}
		}
		if t, ok := decimalJSONValue(e.Expr, val, ev).(JSONText); ok {
			return t, nil // CAST(1.50 AS JSON) keeps the DECIMAL's scale: 1.50
		}
	case "YEAR":
		// A DATE or DATETIME value is its year (CAST(d AS YEAR) of
		// 2024-05-01 is 2024, its number 20240501 is no year).
		if te, ok := ev.(TemporalNumberEvaluator); ok {
			if v, ok := te.TemporalNumber(e.Expr, val); ok {
				if n, ok := v.(int64); ok {
					if n >= 10000000000 {
						n /= 10000000000
					} else {
						n /= 10000
					}
					val = n
				}
			}
		}
		if te, ok := ev.(TemporalCastEvaluator); ok {
			return te.EvalTemporalCast(e.Operand(val), "YEAR", -1)
		}
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL":
		// A DATE, DATETIME or TIME value cast to a number is its number,
		// as in arithmetic: CAST(d AS SIGNED) is 20060810, not the
		// leading 2006 of its text. ADDTIME/SUBTIME of a string or
		// number is read as its text by SIGNED/UNSIGNED (val_int):
		// CAST(ADDTIME('10:00:00', 1) AS SIGNED) is 10.
		if te, ok := ev.(TemporalNumberEvaluator); ok && !(isIntegerCast(e.TypeName) && untypedAddTime(e.Expr)) {
			if v, ok := te.TemporalNumber(e.Expr, val); ok {
				val = v
			}
		}
		target := "INTEGER"
		switch {
		case isDecimalCastType(e.TypeName):
			target = "DECIMAL"
		case isDoubleCastType(e.TypeName):
			target = "DOUBLE"
		}
		val = jsonColumnNumber(ev, e.Expr, val, target) // CAST(j AS SIGNED) of true is 1
		val = jsonCastNumber(val)
		if _, hex := IsHexLiteral(e.Expr); !hex {
			switch {
			case isDecimalCastType(e.TypeName):
				val = decimalCastText(ev, e.Expr, val)
			case isDoubleCastType(e.TypeName):
				// A TEXT/BLOB column, or a VARCHAR value MySQL's length
				// check misses, reads as a number quietly (val_real).
				val = lobNumber(ev, e.Expr, val)
			}
		}
		// A DOUBLE cast to an integer rounds half to even, as MySQL's
		// rint: CAST(2.5e0 AS SIGNED) is 2 (the DECIMAL 2.5 gives 3).
		if f, ok := val.(float64); ok && math.Abs(f-math.Trunc(f)) == 0.5 {
			switch strings.ToUpper(e.TypeName) {
			case "SIGNED", "UNSIGNED": // CAST AS INTEGER keeps SQLite's truncation
				if approximateExpr(e.Expr, ev, 0) {
					val = math.RoundToEven(f)
				}
			}
		}
	}
	if f, ok := val.(float64); ok && (e.TypeName == "UNSIGNED" || e.TypeName == "SIGNED") {
		repl, err := doubleBigintOverflow(ev, e.Expr, f)
		if err != nil {
			return nil, err
		}
		if repl != nil {
			val = repl
		}
	}
	operand := e.Operand(val)
	if d, ok := operand.(Decimal); ok && (e.TypeName == "SIGNED" || e.TypeName == "UNSIGNED") {
		noteDecimalIntegerClamp(ev, d, e.TypeName == "UNSIGNED")
	}
	var v interface{}
	switch e.TypeName {
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		clamped := false
		if operand == nil {
			v = nil
		} else {
			v, clamped, err = e.applyDecimal(operand, ev.EvalCast)
		}
		if clamped && err == nil {
			if cn, ok := ev.(ConversionNoter); ok {
				// A warning, and in a strict data change the error.
				name := e.ItemName
				if name == "" {
					name = "(null)" // a CAST inside an expression has no name in MySQL
				}
				cn.NoteConversion(fmt.Errorf("Out of range value for column '%s' at row 1", name)) //nolint:staticcheck // MySQL's message (1264)
			}
		}
	default:
		v, err = e.Apply(operand, ev.EvalCast)
	}
	if err == nil && (e.TypeName == "UNSIGNED" || e.TypeName == "SIGNED") {
		noteIntegerCastText(ev, e.TypeName, val)
	}
	if err == nil && e.Length >= 0 && v != nil {
		e.noteLengthTruncation(ev, operand)
	}
	return v, err
}

// noteLengthTruncation records MySQL's 1292 for CAST(x AS CHAR(n)) of a
// longer value (an error in strict data changes; BINARY(n) notes its own).
func (e *CastExpr) noteLengthTruncation(ev Evaluator, operand interface{}) {
	cn, ok := ev.(ConversionNoter)
	if !ok {
		return
	}
	var name string
	var n int
	switch strings.ToUpper(e.TypeName) {
	case "CHAR", "VARCHAR", "NCHAR":
		t, err := ev.EvalCast(operand, TokenText)
		s, isText := t.(string)
		if err != nil || !isText {
			return
		}
		name, n = "CHAR", utf8.RuneCountInString(s)
		if n > e.Length {
			cn.NoteConversion(fmt.Errorf("Truncated incorrect %s(%d) value: '%s'", name, e.Length, s)) //nolint:staticcheck // MySQL's message (1292)
		}
	}
}

// TemporalCastNoter records the warnings of CAST(x AS DATE | DATETIME |
// TIME): MySQL's 1292 for a value that is no date or time or is read up
// to junk.
type TemporalCastNoter interface {
	NoteTemporalCast(val, out interface{}, typeName string)
}

// TemporalCastEvaluator converts a value for CAST(x AS DATE | DATETIME[(fsp)]
// | TIMESTAMP | TIME[(fsp)]) as MySQL does; fsp is -1 when not given.
type TemporalCastEvaluator interface {
	EvalTemporalCast(val interface{}, typeName string, fsp int) (interface{}, error)
}

// Operand is the value CAST converts: a hex literal cast to a number is
// its number (CAST(0x41 AS UNSIGNED) is 65), otherwise val.
func (e *CastExpr) Operand(val interface{}) interface{} {
	h, ok := IsHexLiteral(e.Expr)
	if !ok {
		return val
	}
	switch strings.ToUpper(e.TypeName) {
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL":
		return h.HexNumber()
	}
	return val
}

// Apply casts val: base performs the cast to DataType, and the MySQL target
// types refine it. SIGNED/UNSIGNED round a fractional number (half away
// from zero) instead of truncating it, DECIMAL rounds to its scale (0 when
// not given), and CHAR(n) keeps the first n characters. They used to return
// the value unchanged (UNSIGNED, SIGNED) or unrounded (DECIMAL).
func (e *CastExpr) Apply(val interface{}, base func(interface{}, TokenType) (interface{}, error)) (interface{}, error) {
	if val == nil {
		return nil, nil
	}
	switch e.TypeName {
	case "SIGNED", "UNSIGNED":
		// Integers and exact decimals convert without a float64, which
		// holds 53 bits: CAST(9007199254740993 AS SIGNED) lost its last
		// digit and CAST(9223372036854775807 AS SIGNED) overflowed.
		switch x := val.(type) {
		case int64:
			if x < 0 && e.TypeName == "UNSIGNED" {
				return uint64(x), nil // #nosec G115 -- MySQL's reinterpretation
			}
			return x, nil
		case int:
			val = int64(x)
			if x < 0 && e.TypeName == "UNSIGNED" {
				return uint64(int64(x)), nil // #nosec G115 -- MySQL's reinterpretation
			}
			return val, nil
		case Decimal:
			if v, ok := exactDecimalToInteger(x, e.TypeName == "UNSIGNED"); ok {
				val = v
			}
		case string:
			if v, ok := bigIntegerText(x); ok {
				val = v
			}
		}
		if f, ok := val.(float64); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
			val = math.Round(f)
			// Past BIGINT a DOUBLE saturates, as MySQL's double-to-integer
			// conversion does for SIGNED and UNSIGNED alike: CAST(1e19 AS
			// SIGNED) and CAST(2e19 AS UNSIGNED) are 9223372036854775807
			// (SIGNED wrapped to -8446744073709551616), and below it
			// -9223372036854775808, which UNSIGNED reads as 2^63.
			switch f = val.(float64); {
			case f >= 1<<63:
				val = int64(math.MaxInt64)
			case f < -(1 << 63):
				val = int64(math.MinInt64)
			}
		}
		if u, ok := val.(uint64); ok {
			if e.TypeName == "SIGNED" || u <= math.MaxInt64 {
				return int64(u), nil // #nosec G115 -- MySQL's reinterpretation
			}
			return u, nil
		}
		v, err := base(val, TokenInteger)
		// UNSIGNED of a negative integer is its 64-bit two's complement:
		// CAST(-5 AS UNSIGNED) is 18446744073709551611.
		if n, ok := v.(int64); ok && err == nil && n < 0 && e.TypeName == "UNSIGNED" {
			return uint64(n), nil // #nosec G115 -- MySQL's reinterpretation
		}
		return v, err
	case "FLOAT":
		// CAST AS FLOAT (FLOAT(p) with p <= 24) is single precision:
		// CAST(1.1 AS FLOAT) + 0 is 1.100000023841858, and a value past
		// float32's range is 1690, as in MySQL.
		v, err := base(val, e.DataType)
		if f, ok := v.(float64); ok && err == nil && e.Length <= 24 {
			if math.Abs(f) > math.MaxFloat32 && !math.IsInf(f, 0) {
				return nil, fmt.Errorf("DOUBLE value is out of range in 'cast(%s as float)'", MySQLDoubleText(f))
			}
			return float64(float32(f)), nil
		}
		return v, err
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		v, _, err := e.applyDecimal(val, base)
		return v, err
	case "CHAR", "VARCHAR", "NCHAR":
		v, err := base(val, TokenText)
		s, ok := v.(string)
		if err != nil || !ok || e.Length < 0 {
			return v, err
		}
		if r := []rune(s); len(r) > e.Length {
			return string(r[:e.Length]), nil
		}
		return s, nil
	}
	return base(val, e.DataType)
}

// applyDecimal is Apply for CAST AS DECIMAL(p,s); clamped reports a value
// past the type's range, clamped to its largest value (MySQL's 1264).
func (e *CastExpr) applyDecimal(val interface{}, base func(interface{}, TokenType) (interface{}, error)) (interface{}, bool, error) {
	scale := e.Scale
	if scale < 0 {
		scale = 0
	}
	// Exact operands stay exact (decimal_value.go).
	var exact *big.Rat
	switch x := val.(type) {
	case Decimal:
		exact = x.Rat()
	case int64:
		exact = new(big.Rat).SetInt64(x)
	case uint64:
		exact = new(big.Rat).SetInt(new(big.Int).SetUint64(x))
	case string:
		if d, ok := ParseExactDecimal(strings.TrimSpace(x)); ok {
			exact = d.Rat()
		}
	case float64:
		// Past float64's exact integers, f*10^scale rounding is off
		// (CAST(2/3*3 AS DECIMAL(30,20)) printed ...0030000): MySQL
		// converts a double through its shortest text.
		if !math.IsInf(x, 0) && !math.IsNaN(x) && math.Abs(x)*math.Pow(10, float64(scale)) >= 1<<53 {
			exact, _ = new(big.Rat).SetString(strconv.FormatFloat(x, 'g', -1, 64))
		}
	}
	// A value past DECIMAL(p,s)'s range is clamped to its largest
	// value, as MySQL does (CAST(99999 AS DECIMAL(4,1)) is 999.9);
	// p defaults to 10.
	precision := e.Length
	if precision <= 0 {
		precision = 10
	}
	if precision < scale {
		precision = scale
	}
	limit := new(big.Rat).SetFrac(
		new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(precision)), nil), big.NewInt(1)),
		new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
	clamped := false
	clamp := func(r *big.Rat) *big.Rat {
		if r.Cmp(limit) > 0 {
			clamped = true
			return limit
		}
		if neg := new(big.Rat).Neg(limit); r.Cmp(neg) < 0 {
			clamped = true
			return neg
		}
		return r
	}
	if exact != nil {
		r := clamp(RoundRat(exact, scale))
		if precision > 18 {
			// Past BIGINT's digits the value stays an exact DECIMAL,
			// so arithmetic on it does too (CAST(1 AS DECIMAL(30,0)) *
			// 9223372036854775807 * 10 failed as a BIGINT overflow).
			return DecimalFromRat(r), clamped, nil
		}
		return ExactFraction(r), clamped, nil
	}
	v, err := base(val, TokenReal)
	f, ok := v.(float64)
	if err != nil || !ok {
		return v, false, err
	}
	if precision > 18 && !math.IsInf(f, 0) && !math.IsNaN(f) {
		if r, okRat := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64)); okRat {
			d := DecimalFromRat(clamp(RoundRat(r, scale)))
			return d, clamped, nil
		}
	}
	f = RoundFloatDecimal(f, scale)
	if r := new(big.Rat); !math.IsInf(f, 0) && !math.IsNaN(f) && r.SetFloat64(f) != nil {
		if c := clamp(r); c != r {
			lf, _ := c.Float64()
			return lf, true, nil
		}
	}
	return f, false, nil
}

// CaseExpr represents a CASE expression
type CaseExpr struct {
	Expr  Expression
	Whens []*WhenClause
	Else  Expression
	// ScaledResult, BranchText, SetOpItem: see FunctionCall.
	ScaledResult bool
	BranchText   bool
	SetOpItem    bool
}

// WhenClause represents a WHEN clause in CASE
type WhenClause struct {
	Condition Expression
	Result    Expression
}

func (e *CaseExpr) nodeType() string { return "CaseExpr" }
func (e *CaseExpr) expressionNode()  {}
func (e *CaseExpr) Evaluate(ev Evaluator) (interface{}, error) {
	// CASE evaluates lazily: only the conditions up to (and including) the
	// first match run, then only that branch's result. Guarded expressions
	// such as CASE WHEN b <> 0 THEN a/b ELSE 0 END must never evaluate a/b
	// when b = 0.
	if e.Expr != nil {
		// Simple CASE. The parser rewrites `CASE x WHEN v` conditions into
		// `x = v` predicates (which evaluate to bool/NULL) while keeping
		// Expr set; manually built ASTs may instead carry raw comparison
		// values. Handle both: a bool/NULL condition value is used as a
		// predicate, anything else is compared against the base value.
		baseVal, err := e.Expr.Evaluate(ev)
		if err != nil {
			return nil, err
		}
		for _, w := range e.Whens {
			condVal, err := w.Condition.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			matched := false
			switch cv := condVal.(type) {
			case nil:
				// UNKNOWN predicate or NULL comparison value: no match.
			case bool:
				matched = cv
			default:
				// Per SQL, a NULL base value never matches any WHEN.
				if baseVal != nil {
					m, err := ev.EvalBinaryExpr(baseVal, condVal, TokenEq)
					if err != nil {
						return nil, err
					}
					b, ok := m.(bool)
					matched = ok && b
				}
			}
			if matched {
				return e.branchValue(w.Result, ev)
			}
		}
	} else {
		// Searched CASE: evaluate conditions in order until one is true.
		for _, w := range e.Whens {
			cond, err := evalConditionOperand(ev, w.Condition)
			if err != nil {
				return nil, err
			}
			if evalConditionTruthy(ev, cond) {
				return e.branchValue(w.Result, ev)
			}
		}
	}
	if e.Else != nil {
		return e.branchValue(e.Else, ev)
	}
	return nil, nil
}

// SubqueryExpr represents a subquery expression
type SubqueryExpr struct {
	Query *SelectStmt
}

func (e *SubqueryExpr) nodeType() string { return "SubqueryExpr" }
func (e *SubqueryExpr) expressionNode()  {}
func (e *SubqueryExpr) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalSubquery(e.Query)
}

// ExistsExpr represents an EXISTS expression
type ExistsExpr struct {
	Subquery *SelectStmt
	Not      bool
}

func (e *ExistsExpr) nodeType() string { return "ExistsExpr" }
func (e *ExistsExpr) expressionNode()  {}
func (e *ExistsExpr) Evaluate(ev Evaluator) (interface{}, error) {
	ok, err := ev.EvalExists(e.Subquery, e.Not)
	return ok, err
}

// WindowExpr represents a window function expression
type WindowExpr struct {
	Function    string         // ROW_NUMBER, RANK, DENSE_RANK, etc.
	Args        []Expression   // Function arguments
	Filter      Expression     // optional FILTER (WHERE ...) predicate
	PartitionBy []Expression   // PARTITION BY clause
	OrderBy     []*OrderByExpr // ORDER BY clause
	Frame       *WindowFrame   // optional ROWS/RANGE frame clause
}

// WindowFrame represents a window frame clause: ROWS|RANGE BETWEEN start AND end.
type WindowFrame struct {
	Mode  string // "ROWS" or "RANGE"
	Start *WindowFrameBound
	End   *WindowFrameBound
}

// WindowFrameBound represents one bound of a window frame.
type WindowFrameBound struct {
	// Type is one of: "UNBOUNDED_PRECEDING", "PRECEDING", "CURRENT_ROW",
	// "FOLLOWING", "UNBOUNDED_FOLLOWING".
	Type   string
	Offset int // row offset for PRECEDING/FOLLOWING
	// Fraction is a RANGE offset that is not a whole number (RANGE 1.5
	// PRECEDING), used instead of Offset when non-zero.
	Fraction float64
	// Unit is the unit of RANGE INTERVAL n unit PRECEDING/FOLLOWING (DAY,
	// HOUR, MONTH, ...); "" for a plain offset.
	Unit string
	// Param is the placeholder of `? PRECEDING|FOLLOWING` in a prepared
	// statement; the engine reads Offset from its argument.
	Param *PlaceholderExpr
}

func (e *WindowExpr) nodeType() string { return "WindowExpr" }
func (e *WindowExpr) expressionNode()  {}
func (e *WindowExpr) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalWindow(e)
}

// CollectWindowExprs appends every WindowExpr nested anywhere within expr to out.
func CollectWindowExprs(expr Expression, out *[]*WindowExpr) {
	switch e := expr.(type) {
	case nil:
		return
	case *WindowExpr:
		*out = append(*out, e)
		for _, a := range e.Args {
			CollectWindowExprs(a, out)
		}
		CollectWindowExprs(e.Filter, out)
		for _, p := range e.PartitionBy {
			CollectWindowExprs(p, out)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				CollectWindowExprs(ob.Expr, out)
			}
		}
	case *AliasExpr:
		CollectWindowExprs(e.Expr, out)
	case *BinaryExpr:
		CollectWindowExprs(e.Left, out)
		CollectWindowExprs(e.Right, out)
	case *UnaryExpr:
		CollectWindowExprs(e.Expr, out)
	case *FunctionCall:
		for _, a := range e.Args {
			CollectWindowExprs(a, out)
		}
		CollectWindowExprs(e.Filter, out)
		for _, ob := range e.OrderBy {
			if ob != nil {
				CollectWindowExprs(ob.Expr, out)
			}
		}
	case *CastExpr:
		CollectWindowExprs(e.Expr, out)
	case *CaseExpr:
		CollectWindowExprs(e.Expr, out)
		for _, w := range e.Whens {
			CollectWindowExprs(w.Condition, out)
			CollectWindowExprs(w.Result, out)
		}
		CollectWindowExprs(e.Else, out)
	case *InExpr:
		CollectWindowExprs(e.Expr, out)
		if e.Subquery == nil {
			for _, item := range e.List {
				CollectWindowExprs(item, out)
			}
		}
	case *BetweenExpr:
		CollectWindowExprs(e.Expr, out)
		CollectWindowExprs(e.Lower, out)
		CollectWindowExprs(e.Upper, out)
	case *LikeExpr:
		CollectWindowExprs(e.Expr, out)
		CollectWindowExprs(e.Pattern, out)
		if e.Escape != nil {
			CollectWindowExprs(e.Escape, out)
		}
	case *IsNullExpr:
		CollectWindowExprs(e.Expr, out)
	case *SubqueryExpr, *ExistsExpr:
		// A subquery's window functions are its own: they run over its
		// rows when it is evaluated, not over the enclosing query's (#58).
		// Collected here, the enclosing query computed them over its own
		// rows and dropped the subquery's errors.
	case *JSONPathExpr:
		CollectWindowExprs(e.Column, out)
	case *JSONContainsExpr:
		CollectWindowExprs(e.Column, out)
		CollectWindowExprs(e.Value, out)
	case *MatchExpr:
		for _, col := range e.Columns {
			CollectWindowExprs(col, out)
		}
		CollectWindowExprs(e.Pattern, out)
	case *RowExpr:
		for _, item := range e.Items {
			CollectWindowExprs(item, out)
		}
	case *UserVarAssign:
		CollectWindowExprs(e.Value, out)
	case *IntervalExpr:
		CollectWindowExprs(e.Value, out)
	}
}

// ExprContainsWindow reports whether expr contains a window function anywhere.
func ExprContainsWindow(expr Expression) bool {
	var ws []*WindowExpr
	CollectWindowExprs(expr, &ws)
	return len(ws) > 0
}

// WindowSpec represents a window specification (OVER clause)
type WindowSpec struct {
	PartitionBy []Expression
	OrderBy     []*OrderByExpr
	Frame       *WindowFrame
}

func (e *WindowSpec) nodeType() string { return "WindowSpec" }
func (e *WindowSpec) expressionNode()  {}
func (e *WindowSpec) Evaluate(Evaluator) (interface{}, error) {
	return nil, fmt.Errorf("window spec cannot be used as expression")
}

// CTEDef represents a CTE (Common Table Expression) definition
type CTEDef struct {
	Name        string
	Columns     []string  // Optional column list
	Query       Statement // *SelectStmt or *UnionStmt (for recursive CTEs)
	IsRecursive bool
}

// SelectStmtWithCTE represents a SELECT statement with CTEs
type SelectStmtWithCTE struct {
	CTEs        []*CTEDef
	IsRecursive bool
	Select      *SelectStmt
}

func (s *SelectStmtWithCTE) nodeType() string { return "SelectStmtWithCTE" }
func (s *SelectStmtWithCTE) statementNode()   {}

// VacuumStmt represents a VACUUM statement
type VacuumStmt struct {
	Table string // Optional table name
}

func (s *VacuumStmt) nodeType() string { return "VacuumStmt" }
func (s *VacuumStmt) statementNode()   {}

// TableMaintenanceStmt is MySQL's ANALYZE, OPTIMIZE, CHECK, CHECKSUM or
// REPAIR TABLE t [, ...]; it returns one result row per table.
type TableMaintenanceStmt struct {
	Op     string // ANALYZE, OPTIMIZE, CHECK, CHECKSUM, REPAIR
	Tables []string
	// Histogram is ANALYZE TABLE's UPDATE or DROP HISTOGRAM ON Columns,
	// WITH Buckets BUCKETS (default 100), AUTO UPDATE, USING DATA 'json'
	// (UsingData set).
	Histogram  string
	Columns    []string
	Buckets    int
	AutoUpdate bool
	UsingData  *string
	// DuplicateColumn is a column the histogram clause names twice (MySQL's
	// 1060); Buckets is 0 for a count past 1..1024 (1690).
	DuplicateColumn string
	// Quick: CHECKSUM TABLE ... QUICK (a live checksum, which InnoDB has
	// none of).
	Quick bool
	// OnPartitions: ALTER TABLE t ANALYZE|CHECK|OPTIMIZE|REPAIR PARTITION
	// Partitions (nil for ALL).
	OnPartitions bool
	Partitions   []string
}

func (s *TableMaintenanceStmt) nodeType() string { return "TableMaintenanceStmt" }
func (s *TableMaintenanceStmt) statementNode()   {}

// AnalyzeStmt represents an ANALYZE statement
type AnalyzeStmt struct {
	Table string // Optional table name
}

func (s *AnalyzeStmt) nodeType() string { return "AnalyzeStmt" }
func (s *AnalyzeStmt) statementNode()   {}

// LockTablesStmt is MySQL's LOCK TABLES t READ|WRITE, ... / UNLOCK
// TABLES, and FLUSH TABLES WITH READ LOCK (Global). The engine holds back
// other sessions' writes to locked tables (pkg/engine/table_locks.go).
type LockTablesStmt struct {
	Unlock bool
	Global bool
	Tables []LockedTable
}

// LockedTable is one table of LOCK TABLES.
type LockedTable struct {
	Name  string
	Write bool
}

// FlushStmt is a MySQL FLUSH statement other than FLUSH TABLES WITH READ
// LOCK (FLUSH TABLES, PRIVILEGES, LOGS, STATUS, ...): accepted, nothing to
// do (tables have no cache to close, grants apply at once).
type FlushStmt struct {
	// Instance is LOCK INSTANCE FOR BACKUP / UNLOCK INSTANCE, which stored
	// functions and triggers may run (FLUSH they may not).
	Instance bool
}

func (s *FlushStmt) nodeType() string { return "FlushStmt" }
func (s *FlushStmt) statementNode()   {}

func (s *LockTablesStmt) nodeType() string { return "LockTablesStmt" }
func (s *LockTablesStmt) statementNode()   {}

// ReindexStmt represents REINDEX [table | index]: rebuild secondary indexes
// from the table rows (all tables when Name is empty).
type ReindexStmt struct {
	Name string
	// KeepKeyFormat rebuilds indexes in their current key format only: set
	// by REPAIR TABLE, never by the parser, so only an explicit REINDEX
	// moves legacy unique prefix indexes to prefix keys.
	KeepKeyFormat bool
}

func (s *ReindexStmt) nodeType() string { return "ReindexStmt" }
func (s *ReindexStmt) statementNode()   {}

// CreateFTSIndexStmt represents a CREATE FULLTEXT INDEX statement
type CreateFTSIndexStmt struct {
	IfNotExists bool
	Index       string
	Table       string
	Columns     []string
	Parser      string // WITH PARSER name
	Invisible   bool
}

func (s *CreateFTSIndexStmt) nodeType() string { return "CreateFTSIndexStmt" }
func (s *CreateFTSIndexStmt) statementNode()   {}

// MatchExpr represents a MATCH ... AGAINST expression for FTS
type MatchExpr struct {
	Columns []Expression
	Pattern Expression
	Mode    string // BOOLEAN MODE, NATURAL LANGUAGE MODE
}

func (e *MatchExpr) nodeType() string { return "MatchExpr" }
func (e *MatchExpr) expressionNode()  {}
func (e *MatchExpr) Evaluate(ev Evaluator) (interface{}, error) {
	return ev.EvalMatch(e, nil)
}

// CreateMaterializedViewStmt represents a CREATE MATERIALIZED VIEW statement
type CreateMaterializedViewStmt struct {
	IfNotExists bool
	Name        string
	Query       *SelectStmt
	RawSQL      string
}

func (s *CreateMaterializedViewStmt) nodeType() string { return "CreateMaterializedViewStmt" }
func (s *CreateMaterializedViewStmt) statementNode()   {}

// DropMaterializedViewStmt represents a DROP MATERIALIZED VIEW statement
type DropMaterializedViewStmt struct {
	IfExists bool
	Name     string
}

func (s *DropMaterializedViewStmt) nodeType() string { return "DropMaterializedViewStmt" }
func (s *DropMaterializedViewStmt) statementNode()   {}

// AliasExpr represents an aliased expression (e.g., SELECT col AS alias)
type AliasExpr struct {
	Expr  Expression
	Alias string
}

func (e *AliasExpr) nodeType() string { return "AliasExpr" }
func (e *AliasExpr) expressionNode()  {}
func (e *AliasExpr) Evaluate(ev Evaluator) (interface{}, error) {
	inner, err := e.Expr.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	return ev.EvalAlias(inner)
}

// RefreshMaterializedViewStmt represents a REFRESH MATERIALIZED VIEW statement
type RefreshMaterializedViewStmt struct {
	Name         string
	Concurrently bool
}

func (s *RefreshMaterializedViewStmt) nodeType() string { return "RefreshMaterializedViewStmt" }
func (s *RefreshMaterializedViewStmt) statementNode()   {}

// AlterTableStmt represents ALTER TABLE ADD/DROP/RENAME
type AlterTableStmt struct {
	Spatial bool // ADD SPATIAL INDEX
	// KeysToggle marks ALTER TABLE ... DISABLE|ENABLE KEYS (a KEYS_HINT
	// action), which InnoDB does not support (note 1031).
	KeysToggle bool
	// Reorder marks ALTER TABLE ... ORDER BY (a KEYS_HINT action): a no-op
	// MySQL runs by copying the table.
	Reorder bool
	// RenameStatement marks a RENAME TABLE statement's renames: renaming
	// a table to its own name is 1050 there, a no-op in ALTER TABLE.
	RenameStatement   bool
	Table             string
	Action            string // "ADD", "DROP", "RENAME_TABLE", "RENAME_COLUMN", "RENAME_INDEX", "ADD_CONSTRAINT", "DROP_CONSTRAINT"
	Column            ColumnDef
	OldName           string // For RENAME COLUMN: old column name
	NewName           string // For RENAME TABLE/COLUMN or DROP COLUMN: new name / dropped column name
	ConstraintName    string
	ConstraintType    string
	ConstraintColumns []string
	// ConstraintColumnOptions are the key part options of
	// ConstraintColumns (CreateIndexStmt.ColumnOptions).
	ConstraintColumnOptions []string
	// ConstraintComment is the COMMENT 'text' of an added index or key.
	ConstraintComment string
	// ConstraintInvisible: the added index is INVISIBLE (or, for
	// INDEX_VISIBILITY, is made invisible); ConstraintParser its FULLTEXT
	// WITH PARSER name.
	ConstraintInvisible bool
	ConstraintParser    string
	ConstraintCheck     Expression
	// ConstraintNotEnforced marks an added CHECK NOT ENFORCED, and for
	// Action "ALTER_CHECK" (ALTER CHECK name [NOT] ENFORCED) the new state.
	ConstraintNotEnforced bool
	ForeignKey            *ForeignKeyDef
	// Position of an added or modified column: First, or After a column
	// (MySQL FIRST / AFTER col); neither keeps it where it is (added: last).
	First bool
	After string
	// AutoIncrement is the next id for Action "AUTO_INCREMENT" (and for
	// "TABLE_OPTIONS" when not negative).
	AutoIncrement int64
	// NewPartitions are ADD PARTITION's definitions (Action
	// "ADD_PARTITION"); PartitionNames name the partitions of
	// "DROP_PARTITION" and "TRUNCATE_PARTITION" (nil: TRUNCATE PARTITION ALL).
	NewPartitions  *PartitionDef
	PartitionNames []string // also REORGANIZE PARTITION's (into NewPartitions)
	// PartitionCount is the n of "COALESCE_PARTITION" (COALESCE PARTITION
	// n) and "ADD_PARTITION_COUNT" (ADD PARTITION PARTITIONS n).
	PartitionCount int
	// ExchangeTable is the table of "EXCHANGE_PARTITION" (EXCHANGE
	// PARTITION PartitionNames[0] WITH TABLE ExchangeTable), whose rows are
	// checked against the partition unless WithoutValidation.
	ExchangeTable     string
	WithoutValidation bool
	// TableCollation and TableComment are the table options of Action
	// "TABLE_OPTIONS" (ALTER TABLE t DEFAULT CHARSET=x COLLATE y
	// COMMENT='z'); TableComment is nil when no COMMENT was given.
	TableCollation string
	// Engine is an ENGINE table option of the statement ("" without one).
	Engine       string
	TableComment *string
	// TableOptions are the display table options of Action
	// "TABLE_OPTIONS" (ROW_FORMAT among them; "" resets one).
	TableOptions map[string]string
	// Algorithm is the value of an ALGORITHM [=] x action (Action
	// "KEYS_HINT"), upper-cased: COPY, INPLACE, INSTANT or DEFAULT.
	Algorithm string
	// Lock is the value of a LOCK [=] x action (Action "KEYS_HINT"):
	// DEFAULT, NONE, SHARED or EXCLUSIVE.
	Lock string
	// Force marks ALTER TABLE ... FORCE (Action "KEYS_HINT"), which
	// rebuilds the table.
	Force bool
	// CopyAlgorithm is set by the engine on MODIFY/CHANGE actions of a
	// statement MySQL runs as ALGORITHM=COPY, which may not change the
	// data of a foreign key's column (1832/1833).
	CopyAlgorithm bool
	// More holds the further actions of ALTER TABLE t action, action, ...
	More []*AlterTableStmt
}

func (s *AlterTableStmt) nodeType() string { return "AlterTableStmt" }
func (s *AlterTableStmt) statementNode()   {}

// ShowTablesStmt represents SHOW TABLES
type ShowTablesStmt struct {
	Full  bool       // SHOW FULL TABLES adds Table_type
	Like  Expression // SHOW TABLES LIKE 'pattern'
	Where Expression // SHOW TABLES WHERE condition (on the result columns)
}

// ShowInfoStmt is a SHOW statement the engine answers from
// information_schema: Kind is VARIABLES, STATUS, WARNINGS, ERRORS,
// TABLE STATUS, ENGINES, COLLATION, CHARACTER SET or PROCESSLIST. Like and Where filter
// the rows as in MySQL.
type ShowInfoStmt struct {
	Kind string
	// Global: SHOW GLOBAL VARIABLES|STATUS, the server's values.
	Global bool
	Like   Expression
	Where  Expression
	// Limit and Offset: SHOW WARNINGS|ERRORS LIMIT [offset,] n (Limited).
	Limit, Offset int
	Limited       bool
}

func (s *ShowInfoStmt) nodeType() string { return "ShowInfoStmt" }
func (s *ShowInfoStmt) statementNode()   {}

func (s *ShowTablesStmt) nodeType() string { return "ShowTablesStmt" }
func (s *ShowTablesStmt) statementNode()   {}

// ShowCreateTableStmt represents SHOW CREATE TABLE <name>, and with Kind
// set SHOW CREATE VIEW, DATABASE, TRIGGER or PROCEDURE <name> (Table holds
// the object's name).
type ShowCreateTableStmt struct {
	Table string
	Kind  string // "" (TABLE), VIEW, DATABASE, TRIGGER, PROCEDURE
	// IfNotExists is SHOW CREATE DATABASE IF NOT EXISTS, whose statement
	// then says /*!32312 IF NOT EXISTS*/.
	IfNotExists bool
}

func (s *ShowCreateTableStmt) nodeType() string { return "ShowCreateTableStmt" }
func (s *ShowCreateTableStmt) statementNode()   {}

// ShowColumnsStmt represents SHOW COLUMNS FROM <table> / DESCRIBE <table>
type ShowColumnsStmt struct {
	Table string
	Full  bool       // SHOW FULL COLUMNS adds Collation, Privileges, Comment
	Like  Expression // SHOW COLUMNS ... LIKE 'pattern'
	Where Expression // SHOW COLUMNS ... WHERE condition
	// Extended: SHOW EXTENDED COLUMNS also lists InnoDB's hidden columns.
	Extended bool
}

func (s *ShowColumnsStmt) nodeType() string { return "ShowColumnsStmt" }
func (s *ShowColumnsStmt) statementNode()   {}

// ShowIndexStmt represents SHOW INDEX|INDEXES|KEYS FROM table.
type ShowIndexStmt struct {
	Table string
	Where Expression // SHOW INDEX ... WHERE condition (on the result columns)
	// Extended: SHOW EXTENDED INDEX also lists the key parts InnoDB adds
	// (hidden columns, the primary key in secondary keys).
	Extended bool
}

func (s *ShowIndexStmt) nodeType() string { return "ShowIndexStmt" }
func (s *ShowIndexStmt) statementNode()   {}

// UseStmt represents USE <database>
// CreateDatabaseStmt is CREATE DATABASE / CREATE SCHEMA. The engine has a
// single database, so it creates nothing (see DB.execute).
type CreateDatabaseStmt struct {
	Name        string
	IfNotExists bool
	Collation   string // from CHARACTER SET / COLLATE ("" without them)
}

func (s *CreateDatabaseStmt) nodeType() string { return "CreateDatabaseStmt" }
func (s *CreateDatabaseStmt) statementNode()   {}

// AlterDatabaseStmt is ALTER DATABASE / ALTER SCHEMA. Its CHARACTER SET /
// COLLATE options set the database's default collation (Collation, "" if
// none); the others change nothing.
type AlterDatabaseStmt struct {
	Name      string
	Collation string
}

func (s *AlterDatabaseStmt) nodeType() string { return "AlterDatabaseStmt" }
func (s *AlterDatabaseStmt) statementNode()   {}

// DropDatabaseStmt is DROP DATABASE / DROP SCHEMA. The engine has a single
// database, known to each session by the name it selected; dropping that
// name drops every table, view and routine in it (see DB.dropDatabase).
type DropDatabaseStmt struct {
	Name     string
	IfExists bool
}

func (s *DropDatabaseStmt) nodeType() string { return "DropDatabaseStmt" }
func (s *DropDatabaseStmt) statementNode()   {}

type UseStmt struct {
	Database string
}

func (s *UseStmt) nodeType() string { return "UseStmt" }
func (s *UseStmt) statementNode()   {}

// SetVarStmt represents SET <variable> = <value> (MySQL compatibility)
type SetVarStmt struct {
	Variable string
	Value    string
	// Assignments holds `name = expression` pairs when every assignment
	// parses that way (SET @a = 1, @b = CONCAT('x', @a)); nil for other
	// SET forms (SET NAMES utf8mb4, SET autocommit = ON).
	Assignments []*SetAssignment
}

// SetAssignment is one `name = expression` of a SET statement; Name keeps
// its @ / @@ / scope prefix (@v, @@session.x, SESSION x).
type SetAssignment struct {
	Name  string
	Value Expression
}

func (s *SetVarStmt) nodeType() string { return "SetVarStmt" }
func (s *SetVarStmt) statementNode()   {}

// ShowDatabasesStmt represents SHOW DATABASES
type ShowDatabasesStmt struct {
	Like, Where Expression // SHOW DATABASES LIKE 'p' | WHERE cond
}

func (s *ShowDatabasesStmt) nodeType() string { return "ShowDatabasesStmt" }
func (s *ShowDatabasesStmt) statementNode()   {}

// DescribeStmt represents DESCRIBE <table>
type DescribeStmt struct {
	Table string
	// Column is DESCRIBE t col's column name or wildcard pattern.
	Column string
}

func (s *DescribeStmt) nodeType() string { return "DescribeStmt" }
func (s *DescribeStmt) statementNode()   {}

// ExplainStmt represents EXPLAIN <query>
type ExplainStmt struct {
	Statement Statement // The statement to explain
	// Format is FORMAT = JSON | TREE | TRADITIONAL, upper case ("" when
	// not given; EXPLAIN ANALYZE is TREE).
	Format string
	// Analyze is true for EXPLAIN ANALYZE, which executes the SELECT and
	// reports actual timing and row counts alongside the estimated plan.
	Analyze bool
}

func (s *ExplainStmt) nodeType() string { return "ExplainStmt" }
func (s *ExplainStmt) statementNode()   {}

// RowInSubqueryEvaluator evaluates (a, b) [NOT] IN (SELECT x, y ...).
type RowInSubqueryEvaluator interface {
	EvalRowInSubquery(row []interface{}, q *SelectStmt, not bool) (interface{}, error)
}

// MapRow returns e with f applied to its items (e itself when f changes
// none), for expression rewriters.
func MapRow(e *RowExpr, f func(Expression) Expression) Expression {
	var items []Expression
	for i, item := range e.Items {
		if x := f(item); x != item && items == nil {
			items = append(make([]Expression, 0, len(e.Items)), e.Items[:i]...)
			items = append(items, x)
		} else if items != nil {
			items = append(items, x)
		}
	}
	if items == nil {
		return e
	}
	return &RowExpr{Items: items}
}

// RowExpr is a row value constructor, (a, b). The parser rewrites row
// comparisons into scalar ones (rowComparison), so a RowExpr only survives
// as the left side of (a, b) IN (SELECT ...) (an InExpr with Subquery) and
// where a row is misused; evaluating it alone is an error. Expression
// walkers must descend into its items (MapRow).
type RowExpr struct {
	Items []Expression
}

func (e *RowExpr) nodeType() string { return "RowExpr" }
func (e *RowExpr) expressionNode()  {}
func (e *RowExpr) Evaluate(Evaluator) (interface{}, error) {
	return nil, fmt.Errorf("row value misused: a row can only be compared with another row")
}
func (e *RowExpr) AcceptVisitor(v ExpressionVisitor, ctx interface{}) interface{} { return e }

// PredicateFunc is an expression computed by Go code, for statements the
// engine builds itself (never parsed or printed): a multi-table DELETE runs
// as a single-table DELETE whose WHERE is the set of rows its join found.
type PredicateFunc struct {
	Fn func(Evaluator) (interface{}, error)
	// Stateful marks a predicate whose answer depends on how often it has
	// been asked (it counts rows down): it must be evaluated once per row of
	// the statement, so probes that only look at a row must not call it.
	Stateful bool
}

func (e *PredicateFunc) nodeType() string                           { return "PredicateFunc" }
func (e *PredicateFunc) expressionNode()                            {}
func (e *PredicateFunc) Evaluate(ev Evaluator) (interface{}, error) { return e.Fn(ev) }

// AcceptVisitor returns the node itself: it has no children.
func (e *PredicateFunc) AcceptVisitor(ExpressionVisitor, interface{}) interface{} { return e }

// binaryCastText is a value's text for CAST AS BINARY: strings and bytes
// as they are, numbers as MySQL writes them.
func binaryCastText(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case float64:
		return MySQLDoubleText(x)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case fmt.Stringer:
		return x.String()
	}
	return fmt.Sprint(v)
}

// OutfileClause is the target of SELECT ... INTO OUTFILE | DUMPFILE.
type OutfileClause struct {
	File string
	Dump bool // INTO DUMPFILE: one row, its values written as they are
	FileFormat
}

// nullIfByEquality evaluates NULLIF(a, b) as MySQL defines it, CASE WHEN
// a = b THEN NULL ELSE a END: the comparison is the = operator's, under
// the operands' collation (NULLIF('a', 'A') is NULL under a _ci one) and
// with a number compared with a string as its leading number (NULLIF(0,
// 'abc') is NULL). The arguments are evaluated again for it, as MySQL
// does. A NULL argument leaves a as it is.
func nullIfByEquality(e *FunctionCall, args []interface{}, ev Evaluator) (interface{}, bool, error) {
	if !strings.EqualFold(e.Name, "NULLIF") || len(e.Args) != 2 || len(args) != 2 {
		return nil, false, nil
	}
	if args[0] == nil || args[1] == nil {
		return args[0], true, nil
	}
	eq, err := (&BinaryExpr{Left: e.Args[0], Operator: TokenEq, Right: e.Args[1]}).Evaluate(ev)
	if err != nil {
		return nil, true, err
	}
	switch x := eq.(type) {
	case bool:
		if x {
			return nil, true, nil
		}
	case int64:
		if x != 0 {
			return nil, true, nil
		}
	}
	return args[0], true, nil
}

// unixTimestampDigits is the fractional digits of UNIX_TIMESTAMP(x)'s
// result when e is one: those of x's text (a DATETIME(3) value's 3); 0
// otherwise.
func unixTimestampDigits(e Expression, ev Evaluator) int {
	fc, ok := e.(*FunctionCall)
	if !ok || !strings.EqualFold(fc.Name, "UNIX_TIMESTAMP") || len(fc.Args) != 1 {
		return 0
	}
	v, err := fc.Args[0].Evaluate(ev)
	if err != nil || v == nil {
		return 0
	}
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case fmt.Stringer:
		text = x.String()
	default:
		return 0
	}
	text = strings.TrimSpace(text)
	i := strings.LastIndexByte(text, '.')
	if i < 0 || !strings.Contains(text, ":") {
		return 0
	}
	n := len(text) - i - 1
	if n > 6 {
		n = 6
	}
	return n
}

// fieldHexNumbers gives FIELD's hex and bit literals their numbers when a
// number takes part, since FIELD then compares as DOUBLE: FIELD(65, 0x41)
// is 1 and FIELD(0, 0x616263) 0 ('abc' read as text was 0), as in MySQL.
func fieldHexNumbers(exprs []Expression, args []interface{}) {
	number := false
	for _, a := range args {
		switch a.(type) {
		case int64, uint64, float64, Decimal, bool, int:
			number = true
		}
	}
	if !number {
		return
	}
	for i, e := range exprs {
		if h, ok := IsHexLiteral(e); ok {
			args[i] = h.HexNumber()
		}
	}
}

// dateAsTimeFunctions read their first argument as a TIME: a DATE value
// is midnight to them (TIME(d) of a DATE column is 00:00:00, as MySQL's
// get_time reads it), while date text is read by its leading number
// (TIME('2024-02-29') is 00:20:24).
var dateAsTimeFunctions = map[string]bool{
	"TIME": true, "HOUR": true, "MINUTE": true, "SECOND": true, "MICROSECOND": true,
	"TIME_TO_SEC": true, "TIME_FORMAT": true, "ADDTIME": true, "SUBTIME": true,
}

// dateAsMidnight is v, the value of e, as the midnight date-time when e
// is DATE-typed (a DATE column, CURDATE(), CAST(x AS DATE), DATE_ADD of
// a date); else v.
func dateAsMidnight(e Expression, v interface{}, ev Evaluator) interface{} {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case fmt.Stringer:
		if _, isDecimal := v.(Decimal); isDecimal {
			return v
		}
		s = x.String()
	default:
		return v
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok || tt.TemporalType(e, v) != "DATE" {
		return v
	}
	if t := strings.TrimSpace(s); len(t) == 10 && t[4] == '-' && t[7] == '-' {
		return t + " 00:00:00"
	}
	return v
}

// timeAsDateArguments are the date parameters of the functions that read
// a TIME value as the date-time it is on the statement's day, as MySQL's
// get_date does: DATE_FORMAT(time_col, '%H:%i') is '10:30' and
// DATE(time_col) today (they were NULL).
var timeAsDateArguments = map[string][]int{
	"DATE": {0}, "YEAR": {0}, "MONTH": {0}, "DAY": {0}, "DAYOFMONTH": {0}, "DAYNAME": {0},
	"DAYOFWEEK": {0}, "DAYOFYEAR": {0}, "WEEK": {0}, "WEEKDAY": {0}, "WEEKOFYEAR": {0},
	"YEARWEEK": {0}, "QUARTER": {0}, "MONTHNAME": {0}, "LAST_DAY": {0}, "TO_DAYS": {0},
	"TO_SECONDS": {0}, "UNIX_TIMESTAMP": {0}, "DATE_FORMAT": {0}, "TIMESTAMP": {0},
	"CONVERT_TZ": {0}, "DATEDIFF": {0, 1}, "TIMESTAMPDIFF": {1, 2},
}

// dateArgumentsAsDatetimes types TIMEDIFF's DATE arguments as MySQL
// does: two DATE values (or a DATE and date text, which takes its type)
// subtract as midnight date-times (24:00:00 for consecutive days), and a
// DATE with a DATETIME or a time is NULL; untyped date text next to a
// time is left to the handler, which reads it as a time.
func dateArgumentsAsDatetimes(exprs []Expression, args []interface{}, ev Evaluator) {
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok || len(args) != 2 {
		return
	}
	text := func(i int) (string, bool) {
		switch x := args[i].(type) {
		case string:
			return strings.TrimSpace(x), true
		case fmt.Stringer: // a scanned column's text
			return strings.TrimSpace(x.String()), true
		}
		return "", false
	}
	isDate := func(i int) bool {
		s, isText := text(i)
		return isText && len(s) == 10 && tt.TemporalType(exprs[i], s) == "DATE"
	}
	dateText := func(i int) bool {
		s, isText := text(i)
		return isText && dateOnlyLiteral.MatchString(s)
	}
	da, db := isDate(0), isDate(1)
	switch {
	case !da && !db:
		return
	case (da || dateText(0)) && (db || dateText(1)):
		for i := range args {
			s, _ := text(i)
			args[i] = s + " 00:00:00"
		}
	default:
		args[0] = nil // a DATE with a DATETIME or a time
	}
}

// dateOnlyLiteral is date text without a time.
var dateOnlyLiteral = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

// timeArgumentsAsDatetimes replaces TIME-typed arguments at positions by
// their date-time on the statement's day.
func timeArgumentsAsDatetimes(positions []int, exprs []Expression, args []interface{}, ev Evaluator) {
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return
	}
	td, ok := ev.(TimeAsDatetimeEvaluator)
	if !ok {
		return
	}
	for _, i := range positions {
		if i >= len(args) || args[i] == nil || tt.TemporalType(exprs[i], args[i]) != "TIME" {
			continue
		}
		if dt, ok := td.TimeAsDatetime(args[i]); ok {
			args[i] = dt
		}
	}
}

// timeForDateInterval is a TIME-typed operand of date arithmetic with an
// interval that has date parts (DAY, MONTH, DAY_HOUR, ...) as the
// date-time it is on the statement's day, as MySQL computes
// time_col + INTERVAL 1 DAY (a DATETIME; it was NULL). With a time-only
// interval the TIME stays a TIME.
func timeForDateInterval(ev Evaluator, e Expression, v, interval interface{}) interface{} {
	iv, ok := interval.(IntervalValue)
	if !ok || v == nil {
		return v
	}
	switch iv.Unit {
	case "DAY", "WEEK", "MONTH", "QUARTER", "YEAR", "YEAR_MONTH":
	default:
		if !strings.HasPrefix(iv.Unit, "DAY_") {
			return v
		}
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok || tt.TemporalType(e, v) != "TIME" {
		return v
	}
	if td, ok := ev.(TimeAsDatetimeEvaluator); ok {
		if dt, ok := td.TimeAsDatetime(v); ok {
			return dt
		}
	}
	return v
}

// columnBeatsBinaryLiteral reports a binary pattern that is a literal
// (0x6162, _binary 'ab') matched against an operand of a case-insensitive
// column collation: the column's collation decides, as in MySQL (a
// coercible binary literal loses to an implicit collation), so t LIKE
// _binary 'ab' of t = 'Ab' is true.
func columnBeatsBinaryLiteral(ev Evaluator, operand, pattern Expression) bool {
	lit, ok := pattern.(*StringLiteral)
	if !ok || !(lit.Hex || strings.EqualFold(lit.Introducer, "_binary")) {
		return false
	}
	return comparisonFold(ev, operand, pattern) != nil
}

// isIntegerCast reports CAST AS SIGNED/UNSIGNED.
func isIntegerCast(typeName string) bool {
	return typeName == "SIGNED" || typeName == "UNSIGNED"
}

// UntypedAddTime reports ADDTIME/SUBTIME whose first argument is a string
// or number literal: MySQL's result is then a string.
func UntypedAddTime(e Expression) bool { return untypedAddTime(e) }

// untypedAddTime is UntypedAddTime.
func untypedAddTime(e Expression) bool {
	f, ok := e.(*FunctionCall)
	if !ok || len(f.Args) != 2 || !(strings.EqualFold(f.Name, "ADDTIME") || strings.EqualFold(f.Name, "SUBTIME")) {
		return false
	}
	a := f.Args[0]
	if u, isUnary := a.(*UnaryExpr); isUnary && u.Operator == TokenMinus {
		a = u.Expr
	}
	switch a.(type) {
	case *NumberLiteral, *StringLiteral:
		return true
	}
	return false
}

// allStringLiterals reports a list of string literals and parameters
// (NULLs aside), at least one.
func allStringLiterals(list []Expression) bool {
	n := 0
	for _, item := range list {
		switch x := item.(type) {
		case *NullLiteral:
			continue
		case *StringLiteral:
			if x.Hex {
				return false
			}
		case *PlaceholderExpr:
		default:
			return false
		}
		n++
	}
	return n > 0
}

// fieldBinaryLiteralsOnly reports FIELD arguments whose first is a
// character string and whose others are binary strings (hex or _binary
// literals, binary columns: FIELD(s, b) compares under s's collation) or
// NULL.
func fieldBinaryLiteralsOnly(ev Evaluator, exprs []Expression) bool {
	if len(exprs) < 2 || fieldBinaryFirst(ev, exprs[0]) {
		return false
	}
	for _, e := range exprs[1:] {
		if _, null := e.(*NullLiteral); null {
			continue
		}
		if !binaryLiteralShape(e) && !fieldBinaryFirst(ev, e) {
			return false
		}
	}
	return true
}

// fieldBinaryFirst reports a binary string first argument of FIELD,
// whose comparisons are then binary.
func fieldBinaryFirst(ev Evaluator, e Expression) bool {
	if coercibleBinary(ev, e) {
		return true
	}
	be, ok := ev.(BinaryStringEvaluator)
	return ok && be.IsBinaryString(e)
}

// regexpFunctions are the regular expression functions (REGEXP and RLIKE
// parse to REGEXP_LIKE).
var regexpFunctions = map[string]bool{"REGEXP_LIKE": true, "REGEXP_INSTR": true, "REGEXP_SUBSTR": true, "REGEXP_REPLACE": true}
