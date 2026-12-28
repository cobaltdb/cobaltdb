package catalog

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL limits what a partitioning reads (sql_partition.cc, the
// check_partition_func_processor and check_valid_arguments_processor of
// each item): a BLOB/TEXT/JSON/spatial column is 1502 in any partitioning,
// and a partitioning expression may use only + - * MOD DIV, unary minus
// and a list of integer and date functions (1564), whose date arguments
// are columns of a date type (a constant there, a constant expression, or
// a function of a TIMESTAMP column other than UNIX_TIMESTAMP is
// timezone-dependent, 1486), and must give an integer (1491). The engine
// accepted all of them, so a schema built here did not load into MySQL.

var (
	errPartitionBlob         = errors.New("A BLOB field is not allowed in partition function")                                                //nolint:staticcheck // MySQL's message (1502)
	errPartitionFunction     = errors.New("This partition function is not allowed")                                                           //nolint:staticcheck // MySQL's message (1564)
	errPartitionConstant     = errors.New("Constant, random or timezone-dependent expressions in (sub)partitioning function are not allowed") //nolint:staticcheck // MySQL's message (1486)
	errForeignKeyPartitioned = errors.New("Foreign keys are not yet supported in conjunction with partitioning")                              //nolint:staticcheck // MySQL's message (1506)
	errPartitionWrongType    = errors.New("The PARTITION function returns the wrong type")                                                    //nolint:staticcheck // MySQL's message (1491)
	errPartitionColumnInUse  = "Column '%s' has a partitioning function dependency and cannot be dropped or renamed."                         // MySQL's message (3855)
	partitionDateFunctions   = map[string]bool{"DAY": true, "DAYOFMONTH": true, "DAYOFWEEK": true, "DAYOFYEAR": true, "MONTH": true, "QUARTER": true, "TO_DAYS": true, "TO_SECONDS": true, "WEEKDAY": true, "YEAR": true, "YEARWEEK": true, "DATEDIFF": true}
	partitionTimeFunctions   = map[string]bool{"HOUR": true, "MINUTE": true, "SECOND": true, "MICROSECOND": true, "TIME_TO_SEC": true}
	partitionNumberFunctions = map[string]bool{"ABS": true, "CEILING": true, "CEIL": true, "FLOOR": true, "MOD": true, "INTDIV": true}
)

// blobPartitionType reports a column type no partitioning may read.
func blobPartitionType(col *ColumnDef) bool {
	decl := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if i := strings.IndexAny(decl, " ("); i >= 0 {
		decl = decl[:i]
	}
	switch decl {
	case "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "LONG",
		"JSON", "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON",
		"GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		return true
	}
	return decl == "" && (col.Type == "BLOB" || col.Type == "JSON")
}

func declaredBase(col *ColumnDef) string {
	decl := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if i := strings.IndexAny(decl, " ("); i >= 0 {
		decl = decl[:i]
	}
	return decl
}

// partitionExpressionError checks a partitioning expression as MySQL does.
func partitionExpressionError(expr query.Expression, columns []ColumnDef) error {
	readsColumn := false
	var fnErr, argErr error
	approx := false
	var walk func(e query.Expression, inUnix bool)
	walk = func(e query.Expression, inUnix bool) {
		switch x := e.(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			readsColumn = true
			if col := partitionColumnOf(e, columns); col != nil && declaredBase(col) == "TIMESTAMP" && !inUnix && argErr == nil {
				argErr = errPartitionConstant
			}
		case *query.NumberLiteral:
			if strings.ContainsAny(x.Raw, ".eE") {
				approx = true
			}
		case *query.StringLiteral, *query.NullLiteral, *query.BooleanLiteral:
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
			default:
				if fnErr == nil {
					fnErr = errPartitionFunction
				}
			}
			walk(x.Left, false)
			walk(x.Right, false)
		case *query.UnaryExpr:
			if x.Operator != query.TokenMinus && fnErr == nil {
				fnErr = errPartitionFunction
			}
			walk(x.Expr, false)
		case *query.FunctionCall:
			name := strings.ToUpper(x.Name)
			switch {
			case name == "UNIX_TIMESTAMP":
				if len(x.Args) != 1 || !partitionColumnTyped(x.Args[0], columns, "TIMESTAMP") {
					if argErr == nil {
						argErr = errPartitionConstant
					}
				}
				for _, a := range x.Args {
					walk(a, true)
				}
				return
			case partitionDateFunctions[name] || partitionTimeFunctions[name]:
				want := []string{"DATE", "DATETIME", "TIMESTAMP"}
				if partitionTimeFunctions[name] {
					want = []string{"TIME", "DATETIME", "TIMESTAMP"}
				}
				for _, a := range x.Args {
					if !partitionColumnTyped(a, columns, want...) && argErr == nil {
						argErr = errPartitionConstant
					}
				}
			case partitionNumberFunctions[name]:
			default:
				if fnErr == nil {
					fnErr = errPartitionFunction
				}
			}
			for _, a := range x.Args {
				walk(a, false)
			}
		default:
			if fnErr == nil {
				fnErr = errPartitionFunction
			}
		}
	}
	walk(expr, false)
	switch {
	case fnErr != nil:
		return fnErr
	case argErr != nil:
		return argErr
	case !readsColumn:
		return errPartitionConstant
	case approx:
		return errPartitionWrongType
	}
	return nil
}

func partitionColumnOf(e query.Expression, columns []ColumnDef) *ColumnDef {
	var name string
	switch x := e.(type) {
	case *query.Identifier:
		name = x.Name
		if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
			name = name[dot+1:]
		}
	case *query.QualifiedIdentifier:
		name = x.Column
	default:
		return nil
	}
	return columnNamed(columns, name)
}

// partitionColumnTyped reports a column reference of one of the types.
func partitionColumnTyped(e query.Expression, columns []ColumnDef, types ...string) bool {
	col := partitionColumnOf(e, columns)
	if col == nil {
		return false
	}
	base := declaredBase(col)
	for _, t := range types {
		if base == t {
			return true
		}
	}
	return false
}

// tableIsReferencedLocked reports a foreign key of another table that
// references the table named name.
func (c *Catalog) tableIsReferencedLocked(name string) bool {
	for _, t := range c.tables {
		if strings.EqualFold(t.Name, name) {
			continue
		}
		for _, fk := range t.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, name) {
				return true
			}
		}
	}
	return false
}

// PartitionColumnInUse is partitionColumnInUseError for the engine.
func PartitionColumnInUse(table *TableDef, column string) error {
	return partitionColumnInUseError(table, column)
}

// partitionColumnInUseError is 3855 for a DROP or rename of a column the
// table's partitioning reads.
func partitionColumnInUseError(table *TableDef, column string) error {
	if table == nil || table.Partition == nil {
		return nil
	}
	names := partitionColumnNames(table.Partition)
	names = append(names, table.Partition.Columns...)
	if len(names) == 0 && table.Partition.Type == query.PartitionTypeKey {
		names = table.PrimaryKey // KEY () reads the primary key
	}
	for _, n := range names {
		if strings.EqualFold(n, column) {
			return fmt.Errorf(errPartitionColumnInUse, column)
		}
	}
	return nil
}
