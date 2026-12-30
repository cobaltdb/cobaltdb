package catalog

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL refuses CHECK constraints and generated columns whose expression
// is not a deterministic function of the row: non-deterministic or
// session-dependent builtins (NOW, RAND, UUID, USER, ...), stored
// functions, subqueries, user and system variables, aggregates and window
// functions. They were accepted, so a CHECK (d < NOW()) judged each row
// at write time and a generated column froze a value MySQL would never
// have stored.

// disallowedStoredFunctions maps builtins MySQL refuses in a CHECK or a
// generated column to the name its errors use.
var disallowedStoredFunctions = map[string]string{
	"NOW": "now", "CURRENT_TIMESTAMP": "now", "LOCALTIME": "now", "LOCALTIMESTAMP": "now",
	"SYSDATE": "sysdate", "UNIX_TIMESTAMP": "unix_timestamp", "UTC_TIMESTAMP": "utc_timestamp",
	"UTC_DATE": "utc_date", "UTC_TIME": "utc_time", "CURDATE": "curdate", "CURRENT_DATE": "curdate",
	"CURTIME": "curtime", "CURRENT_TIME": "curtime", "RAND": "rand", "UUID": "uuid",
	"UUID_SHORT": "uuid_short", "CONNECTION_ID": "connection_id", "USER": "user",
	"SESSION_USER": "user", "SYSTEM_USER": "user", "CURRENT_USER": "current_user",
	"DATABASE": "database", "SCHEMA": "database", "LAST_INSERT_ID": "last_insert_id",
	"FOUND_ROWS": "found_rows", "ROW_COUNT": "row_count", "SLEEP": "sleep", "GET_LOCK": "get_lock",
	"RELEASE_LOCK": "release_lock", "RELEASE_ALL_LOCKS": "release_all_locks",
	"IS_FREE_LOCK": "is_free_lock", "IS_USED_LOCK": "is_used_lock", "BENCHMARK": "benchmark",
	"VERSION": "version()", "LOAD_FILE": "load_file",
}

// disallowedDefaultFunctions are the builtins MySQL refuses in a DEFAULT
// (expr), where NOW(), RAND(), UUID(), USER() and DATABASE() are allowed
// (3770; checked by MySQL 8.4).
var disallowedDefaultFunctions = map[string]bool{
	"LAST_INSERT_ID": true, "FOUND_ROWS": true, "ROW_COUNT": true, "SLEEP": true, "GET_LOCK": true,
	"RELEASE_LOCK": true, "RELEASE_ALL_LOCKS": true, "IS_FREE_LOCK": true, "IS_USED_LOCK": true,
	"BENCHMARK": true, "VERSION": true, "LOAD_FILE": true,
}

var errUnstorableExpr = errors.New("this expression cannot be stored in a table definition")

var errInvalidGroupFunction = errors.New("Invalid use of group function") //nolint:staticcheck // MySQL's message (1111)

// storedExprViolation names what MySQL refuses in expr: kind is
// "function" (name the function as MySQL's message writes it),
// "unstorable", "subquery", "variable", "aggregate" or "window" (name the function);
// kind is "" when expr is allowed.
func (c *Catalog) storedExprViolation(expr query.Expression) (kind, name string) {
	return c.exprViolation(expr, true)
}

// exprViolation is storedExprViolation; builtins reports the
// non-deterministic builtins too (a DEFAULT may call NOW() or RAND()).
func (c *Catalog) exprViolation(expr query.Expression, builtins bool) (kind, name string) {
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if kind != "" {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.MatchExpr, *query.VectorLiteral, *query.PlaceholderExpr, *query.DefaultExpr:
				// These have SQL spellings in views and routine statements,
				// but are not supported as stored table expressions.
				kind = "unstorable"
				return
			case *query.SubqueryExpr, *query.ExistsExpr, *query.SelectStmt:
				kind = "subquery"
				return
			case *query.InExpr:
				if x.Subquery != nil {
					kind = "subquery"
					return
				}
			case *query.Identifier:
				if strings.HasPrefix(x.Name, "@") {
					kind = "variable"
				}
				return
			case *query.UserVariable, *query.UserVarAssign:
				kind = "variable"
				return
			case *query.WindowExpr:
				kind, name = "window", strings.ToLower(x.Function)
				return
			case *query.FunctionCall:
				fn := strings.ToUpper(x.Name)
				if n, bad := disallowedStoredFunctions[fn]; bad && (builtins || disallowedDefaultFunctions[fn]) {
					kind, name = "function", n
					return
				}
				if isAggregateCall(x) {
					kind = "aggregate"
					return
				}
				if proc, stored := c.procedures[RoutineKey(x.Name, true)]; stored {
					kind, name = "function", "`"+proc.Name+"`"
					return
				}
			case query.UserVariables:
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
	walk(reflect.ValueOf(expr))
	return kind, name
}

// checkConstraintAllowed is MySQL's error for a CHECK constraint named
// name whose expression it refuses (3814, 3815, 3816, 1111, 3593).
func (c *Catalog) checkConstraintAllowed(name string, expr query.Expression) error {
	switch kind, fn := c.storedExprViolation(expr); kind {
	case "unstorable":
		return errUnstorableExpr
	case "function":
		return fmt.Errorf("An expression of a check constraint '%s' contains disallowed function: %s.", name, fn) //nolint:staticcheck // MySQL's message (3814)
	case "subquery":
		return fmt.Errorf("An expression of a check constraint '%s' contains disallowed function.", name) //nolint:staticcheck // MySQL's message (3815)
	case "variable":
		return fmt.Errorf("An expression of a check constraint '%s' cannot refer to a user or system variable.", name) //nolint:staticcheck // MySQL's message (3816)
	case "aggregate":
		return errInvalidGroupFunction
	case "window":
		return fmt.Errorf("You cannot use the window function '%s' in this context.'", fn) //nolint:staticcheck // MySQL's message (3593), its quote included
	}
	return nil
}

// generatedColumnAllowed is MySQL's error for a generated column whose
// expression it refuses (3763, 3102, 3772, 1111, 3593).
func (c *Catalog) generatedColumnAllowed(column string, expr query.Expression) error {
	switch kind, fn := c.storedExprViolation(expr); kind {
	case "unstorable":
		return errUnstorableExpr
	case "function":
		return fmt.Errorf("Expression of generated column '%s' contains a disallowed function: %s.", column, fn) //nolint:staticcheck // MySQL's message (3763)
	case "subquery":
		return fmt.Errorf("Expression of generated column '%s' contains a disallowed function.", column) //nolint:staticcheck // MySQL's message (3102)
	case "variable":
		return fmt.Errorf("Default value expression of column '%s' cannot refer user or system variables.", column) //nolint:staticcheck // MySQL's message (3772)
	case "aggregate":
		return errInvalidGroupFunction
	case "window":
		return fmt.Errorf("You cannot use the window function '%s' in this context.'", fn) //nolint:staticcheck // MySQL's message (3593), its quote included
	}
	return nil
}

// FunctionalKeyPartAllowed is MySQL's error for a functional key part of
// index it refuses (3758, 3772, 1111, 3593): the restrictions of a
// generated column, named after the index.
func (c *Catalog) FunctionalKeyPartAllowed(index string, expr query.Expression) error {
	c.mu.RLock()
	kind, fn := c.storedExprViolation(expr)
	c.mu.RUnlock()
	// A KeyDefinitionError: CREATE TABLE's key loop passes it on as is.
	switch kind {
	case "unstorable":
		return &KeyDefinitionError{errUnstorableExpr.Error()}
	case "function", "subquery":
		return &KeyDefinitionError{fmt.Sprintf("Expression of functional index '%s' contains a disallowed function.", index)} // MySQL's message (3758)
	case "variable":
		return &KeyDefinitionError{fmt.Sprintf("Default value expression of column '%s' cannot refer user or system variables.", index)} // MySQL's message (3772)
	case "aggregate":
		return &KeyDefinitionError{errInvalidGroupFunction.Error()}
	case "window":
		return &KeyDefinitionError{fmt.Sprintf("You cannot use the window function '%s' in this context.'", fn)} // MySQL's message (3593), its quote included
	}
	return nil
}

// checkTableExpressionsAllowed checks every CHECK constraint of t, named
// as information_schema names them, by its parsed expression (the stored
// text of a subquery does not parse back).
func (c *Catalog) checkTableExpressionsAllowed(t *TableDef) error {
	names := tableChecks(t)
	k := 0
	// column is the column of a column-level check, "" for a table one.
	next := func(expr query.Expression, text, column string) error {
		if k >= len(names) {
			return nil
		}
		name := names[k].name
		k++
		if expr == nil {
			parsed, err := query.ParseExpression(text)
			if err != nil {
				return nil
			}
			expr = parsed
		}
		if err := c.checkConstraintAllowed(name, expr); err != nil {
			return err
		}
		if column != "" {
			if bad := unknownColumnIn(expr, []ColumnDef{{Name: column}}); bad != "" {
				return fmt.Errorf("Column check constraint '%s' references other column.", name) //nolint:staticcheck // MySQL's message (3813)
			}
		} else if bad := unknownColumnIn(expr, t.Columns); bad != "" {
			return fmt.Errorf("Check constraint '%s' refers to non-existing column '%s'.", name, bad) //nolint:staticcheck // MySQL's message (3820)
		}
		if err := checkAutoIncrementReference(name, expr, t.Columns); err != nil {
			return err
		}
		return storableExprText(text, t.Columns)
	}
	for _, col := range t.Columns {
		if declaredCheck(col) != "" {
			if err := next(col.Check, col.CheckStr, col.Name); err != nil {
				return err
			}
		}
	}
	for _, chk := range t.Checks {
		if err := next(chk.Check, chk.CheckStr, ""); err != nil {
			return err
		}
	}
	return nil
}

// checkAutoIncrementReference is MySQL's 3818 for a CHECK constraint
// reading an AUTO_INCREMENT column (its value is assigned after checks).
func checkAutoIncrementReference(name string, expr query.Expression, cols []ColumnDef) error {
	var others []ColumnDef
	auto := false
	for _, col := range cols {
		if col.AutoIncrement {
			auto = true
			continue
		}
		others = append(others, col)
	}
	if !auto || unknownColumnIn(expr, others) == "" || unknownColumnIn(expr, cols) != "" {
		return nil
	}
	return fmt.Errorf("Check constraint '%s' cannot refer to an auto-increment column.", name) //nolint:staticcheck // MySQL's message (3818)
}

// defaultExprAllowed is MySQL's error for a DEFAULT (expr) it refuses:
// subqueries (3769), stored functions (3770), user or system variables
// (3772), aggregates (1111) and window functions (3593). A DEFAULT with a
// subquery was stored as text that does not parse, so the database failed
// to open.
func (c *Catalog) defaultExprAllowed(col *ColumnDef) error {
	if col == nil || col.defaultExpr == nil {
		return nil
	}
	if err := c.defaultExprKindAllowed(col); err != nil {
		return err
	}
	return storableExprText(exprToSQL(col.defaultExpr), []ColumnDef{*col})
}

func (c *Catalog) defaultExprKindAllowed(col *ColumnDef) error {
	switch kind, fn := c.exprViolation(col.defaultExpr, false); kind {
	case "unstorable":
		return errUnstorableExpr
	case "function":
		return fmt.Errorf("Default value expression of column '%s' contains a disallowed function: %s.", col.Name, fn) //nolint:staticcheck // MySQL's message (3770)
	case "subquery":
		return fmt.Errorf("Default value expression of column '%s' contains a disallowed function.", col.Name) //nolint:staticcheck // MySQL's message (3769)
	case "variable":
		return fmt.Errorf("Default value expression of column '%s' cannot refer user or system variables.", col.Name) //nolint:staticcheck // MySQL's message (3772)
	case "aggregate":
		return errInvalidGroupFunction
	case "window":
		return fmt.Errorf("You cannot use the window function '%s' in this context.'", fn) //nolint:staticcheck // MySQL's message (3593), its quote included
	}
	return nil
}

// storableExprText refuses a CHECK or DEFAULT expression whose stored
// text would not parse back: the next open would fail on it.
func storableExprText(text string, cols []ColumnDef) error {
	if text == "" {
		return nil
	}
	if _, err := parseStoredExpression(text, cols); err != nil {
		return fmt.Errorf("this expression cannot be stored in a table definition: its SQL text does not read back (%v)", err)
	}
	return nil
}

// UnknownColumnIn is unknownColumnIn for the engine's ALTER TABLE checks.
func UnknownColumnIn(expr query.Expression, cols []ColumnDef) string {
	return unknownColumnIn(expr, cols)
}

// unknownColumnIn is the first column name expr reads outside subqueries
// that is none of cols or extra, or "": MySQL refuses CHECK and generated
// column expressions naming a missing column (1054, 3820, 3813), which
// were accepted and failed every later write.
func unknownColumnIn(expr query.Expression, cols []ColumnDef, extra ...string) string {
	bad := ""
	walkColumnRefs(expr, func(e query.Expression) {
		name := ""
		switch x := e.(type) {
		case *query.Identifier:
			name = x.Name
			if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
				name = name[dot+1:]
			}
		case *query.QualifiedIdentifier:
			name = x.Column
		}
		if bad != "" || name == "" {
			return
		}
		for _, col := range cols {
			if strings.EqualFold(col.Name, name) {
				return
			}
		}
		for _, n := range extra {
			if strings.EqualFold(n, name) {
				return
			}
		}
		bad = name
	})
	return bad
}

// unknownGeneratedColumnError is MySQL's 1054 for a generated column
// expression naming a missing column.
func unknownGeneratedColumnError(column string) error {
	return fmt.Errorf("Unknown column '%s' in 'generated column function'", column) //nolint:staticcheck // MySQL's message (1054)
}

// errGeneratedColumnOrder is MySQL's 3107.
var errGeneratedColumnOrder = fmt.Errorf("Generated column can refer only to generated columns defined prior to it.") //nolint:staticcheck // MySQL's message (3107)

// generatedColumnOrderError is 3107 when a generated column of cols reads
// itself or a generated column defined after it (ordinary columns may be
// read wherever they are).
func generatedColumnOrderError(cols []ColumnDef) error {
	pos := make(map[string]int, len(cols))
	for i := range cols {
		pos[strings.ToLower(cols[i].Name)] = i
	}
	for i := range cols {
		expr := cols[i].generatedExpr
		if expr == nil {
			continue
		}
		bad := false
		walkColumnRefs(expr, func(e query.Expression) {
			name := ""
			switch x := e.(type) {
			case *query.Identifier:
				name = x.Name
			case *query.QualifiedIdentifier:
				name = x.Column
			}
			if j, ok := pos[strings.ToLower(name)]; ok && j >= i && cols[j].generatedExpr != nil {
				bad = true
			}
		})
		if bad {
			return errGeneratedColumnOrder
		}
	}
	return nil
}
