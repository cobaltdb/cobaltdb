package catalog

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SHOW CREATE TABLE / VIEW in MySQL's dialect. mysqldump copies this text
// into its dumps, and MySQL's CREATE TABLE carries the table's indexes, so
// the engine's own schema text (AUTOINCREMENT, storage classes such as REAL
// for DECIMAL(10,2), no secondary indexes) made dumps that MySQL rejected
// and that lost every index when loaded back. The text uses backquoted
// identifiers, the declared column types and KEY clauses, and parses as a
// CobaltDB statement as well.

// MySQLServerVersion is the MySQL version the engine reports (VERSION(),
// @@version, the MySQL protocol handshake). It was 5.7.0, which made
// clients that require MySQL 8 (Django needs 8.0.11) refuse to connect and
// others pick 5.7 code paths, although the engine speaks MySQL 8 SQL
// (window functions, CTEs, JSON_TABLE-free JSON functions, roles aside).
// The engine follows MySQL 8.4 (the LTS its behavior is compared with), and
// Moodle 5 refuses a server older than 8.4.
const MySQLServerVersion = "8.4.6-CobaltDB"

// DefaultCollation is the collation the engine reports and uses by default
// for strings (information_schema, SHOW CREATE TABLE, @@collation_*), matching
// MySQL 8.4 (#13). Explicit COLLATE clauses and persisted table collations
// continue to override this default.
const DefaultCollation = "utf8mb4_0900_ai_ci"

// mysqlQuote backquotes an identifier.
func mysqlQuote(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func mysqlQuoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = mysqlQuote(n)
	}
	return strings.Join(q, ",")
}

// mysqlQuoteListSpaced is mysqlQuoteList joined by ", ", as MySQL writes
// a foreign key's columns (key columns have no space).
func mysqlQuoteListSpaced(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = mysqlQuote(n)
	}
	return strings.Join(q, ", ")
}

// mysqlColumnTypeText is the column's type as MySQL prints it.
func mysqlColumnTypeText(col ColumnDef) string {
	if d, ok := mysqlDeclaredColumnType(col.SQLType); ok {
		return d.columnType
	}
	if strings.EqualFold(col.Type, "VECTOR") && col.Dimensions > 0 {
		return fmt.Sprintf("vector(%d)", col.Dimensions)
	}
	dataType, _, _, _ := mysqlColumnType(col.Type)
	return dataType
}

var mysqlLiteralDefault = regexp.MustCompile(`(?i)^('.*'|-?[0-9.]+([eE][-+]?[0-9]+)?|NULL|TRUE|FALSE|CURRENT_TIMESTAMP(\(\d*\))?|NOW\(\d*\)|LOCALTIME(STAMP)?(\(\d*\))?|CURRENT_DATE(\(\))?|CURRENT_TIME(\(\d*\))?)$`)

// mysqlDefaultText is a DEFAULT clause's value: literals as they are, other
// expressions in parentheses as MySQL 8 requires.
func mysqlDefaultText(def string) string {
	switch strings.ToUpper(def) { // MySQL stores BOOLEAN defaults as 1/0
	case "TRUE":
		return "'1'"
	case "FALSE":
		return "'0'"
	}
	if mysqlLiteralDefault.MatchString(def) {
		if mysqlNumericDefault.MatchString(def) {
			return "'" + def + "'" // MySQL quotes numeric defaults: DEFAULT '0'
		}
		return mysqlTemporalFunction(def) // CURRENT_TIMESTAMP, not CURRENT_TIMESTAMP() or NOW()
	}
	return "(" + mysqlGeneratedText(def) + ")"
}

var mysqlNumericDefault = regexp.MustCompile(`^-?[0-9.]+([eE][-+]?[0-9]+)?$`)

// mysqlColumnDefaultText is mysqlDefaultText with a DECIMAL(p,s) column's
// numeric default written to its scale ('1.50'), as MySQL stores it.
func mysqlColumnDefaultText(col ColumnDef) string {
	if bits, ok := mysqlBitDefault(&col); ok {
		return bits // MySQL shows a BIT default as b'101'
	}
	if col.DefaultIsExpr && !strings.EqualFold(col.Default, "NULL") {
		return "(" + mysqlGeneratedText(col.Default) + ")" // DEFAULT (now()), DEFAULT (_utf8mb4'x')
	}
	if show, _, ok := literalDefaultTexts(&col); ok {
		return show // INT DEFAULT 0x41 is '65', DATE DEFAULT 101 '2000-01-01'
	}
	// MySQL 8 takes a TEXT, BLOB or JSON default only as an expression:
	// a literal one (`longtext NOT NULL DEFAULT ''`) made a dump that
	// MySQL refused to load (1101).
	if t := mysqlColumnTypeText(col); (strings.HasSuffix(t, "text") || strings.HasSuffix(t, "blob") || t == "json") &&
		!strings.EqualFold(col.Default, "NULL") && !strings.HasPrefix(col.Default, "(") {
		return "(" + mysqlGeneratedText(col.Default) + ")"
	}
	if text, ok := temporalDefaultText(&col); ok {
		return "'" + text + "'" // DATE DEFAULT '2024-1-2' is '2024-01-02'
	}
	def := col.Default
	if len(def) >= 2 && def[0] == '\'' && def[len(def)-1] == '\'' && mysqlNumericDefault.MatchString(def[1:len(def)-1]) {
		def = def[1 : len(def)-1] // DEFAULT '0' of a DECIMAL is its number
	}
	if mysqlNumericDefault.MatchString(def) {
		if d, ok := mysqlDeclaredColumnType(col.SQLType); ok {
			if f, err := strconv.ParseFloat(def, 64); err == nil {
				if s, ok := d.scale.(int64); ok && d.dataType == "decimal" {
					t := strconv.FormatFloat(f, 'f', int(s), 64)
					if strings.Trim(t, "-0.") == "" {
						t = strings.TrimPrefix(t, "-") // DECIMAL has no negative zero: '-0.00' is '0.00'
					}
					return "'" + t + "'"
				}
				if d.dataType == "float" || d.dataType == "double" {
					if s, ok := d.scale.(int64); ok {
						return "'" + strconv.FormatFloat(f, 'f', int(s), 64) + "'" // double(15,4): '0.0000'
					}
					return "'" + strconv.FormatFloat(f, 'f', -1, 64) + "'" // '0.0' is '0'
				}
			}
		}
	}
	// A BINARY(n) default is stored padded with 0x00 bytes, which MySQL
	// prints as \0.
	if n := declaredLimitsFor(col.SQLType).binaryLen; n > 0 && len(def) >= 2 && def[0] == '\'' && def[len(def)-1] == '\'' {
		if v, ok := columnDefaultValue(def).(string); ok && len(v) <= n {
			v += strings.Repeat("\x00", n-len(v))
			return "'" + strings.NewReplacer(`\`, `\\`, "'", "''", "\x00", `\0`).Replace(v) + "'"
		}
	}
	return mysqlDefaultText(col.Default)
}

// temporalDefaultText is a DATE/DATETIME/TIMESTAMP/TIME/YEAR or integer
// column's literal default as the column stores it, as MySQL shows it:
// DATE '2024-1-2' is 2024-01-02, TIME(2) '10:00:00' is 10:00:00.00, YEAR
// 24 is 2024, SMALLINT 2.75 is 3, INT 0x10 is 16. ok is false for other
// columns and defaults (functions, NULL).
func temporalDefaultText(col *ColumnDef) (string, bool) {
	if col.SQLType == "" || col.DefaultIsExpr || col.Default == "" || strings.EqualFold(col.Default, "NULL") {
		return "", false
	}
	l := declaredLimitsFor(col.SQLType)
	integer := integerBaseTypes[hintBaseType(strings.ToUpper(strings.TrimSpace(col.SQLType)))]
	if l.temporal == temporalNone && !l.isTime && !l.isYear && !integer {
		return "", false
	}
	def := col.Default
	if integer {
		// INT DEFAULT 0x10 is 16, as MySQL shows it.
		if m := hexDefault.FindStringSubmatch(def); m != nil {
			n, err := strconv.ParseUint(m[1]+m[2], 16, 64)
			if err != nil {
				return "", false
			}
			def = strconv.FormatUint(n, 10)
		}
	}
	if !mysqlNumericDefault.MatchString(def) && !(len(def) >= 2 && def[0] == '\'' && def[len(def)-1] == '\'') {
		return "", false // CURRENT_TIMESTAMP and other functions
	}
	raw := columnDefaultValue(def)
	if text, ok := raw.(string); ok && text == def && strings.ContainsAny(def, "eE") {
		// An exponent literal is a DOUBLE: TIME DEFAULT 1.5e3 is
		// 00:15:00 (read as text it was 00:00:00).
		if f, err := strconv.ParseFloat(def, 64); err == nil {
			raw = f
		}
	}
	v, err := ColumnStoredValue(col, raw)
	if err != nil || v == nil {
		return "", false
	}
	switch x := v.(type) {
	case string:
		return strings.NewReplacer(`\`, `\\`, "'", "''").Replace(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	}
	return "", false
}

// hexDefault is a hex literal default as stored (X'10' or 0x10).
var hexDefault = regexp.MustCompile(`^(?:[xX]'([0-9a-fA-F]*)'|0x([0-9a-fA-F]+))$`)

// integerBaseTypes are the integer declared types whose literal defaults
// MySQL shows as the stored integer (SMALLINT DEFAULT 2.75 is '3').
var integerBaseTypes = map[string]bool{
	"TINYINT": true, "SMALLINT": true, "MEDIUMINT": true, "INT": true, "INTEGER": true, "BIGINT": true,
}

// mysqlNoDefaultType reports whether MySQL prints a nullable column of
// this type without DEFAULT NULL (TEXT and BLOB types).
func mysqlNoDefaultType(col ColumnDef) bool {
	t := mysqlColumnTypeText(col)
	return strings.HasSuffix(t, "text") || strings.HasSuffix(t, "blob")
}

// MySQLCreateTable returns SHOW CREATE TABLE's text for a table.
func (c *Catalog) MySQLCreateTable(name string) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, err := c.getTableLocked(name)
	if err != nil {
		return "", err
	}
	var lines []string
	for _, col := range t.Columns {
		if col.Hidden {
			continue // a functional index part, shown as its key
		}
		line := "  " + mysqlQuote(col.Name) + " " + mysqlColumnTypeText(col)
		line += columnCollationSQL(t, &col)
		if col.Generated != "" {
			kind := col.GeneratedKind
			if kind == "" {
				kind = "STORED"
			}
			line += " GENERATED ALWAYS AS (" + mysqlGeneratedText(col.Generated) + ") " + kind
		}
		if col.NotNull || col.PrimaryKey || containsFold(t.PrimaryKey, col.Name) {
			line += " NOT NULL"
		}
		if col.SRID != nil {
			// After the type, or after NOT NULL, as MySQL writes it.
			line += fmt.Sprintf(" /*!80003 SRID %d */", *col.SRID)
		}
		if col.AutoIncrement {
			line += " AUTO_INCREMENT"
		}
		switch {
		case col.Generated != "" || col.AutoIncrement:
		case col.DefaultIsExpr && strings.EqualFold(col.Default, "NULL"):
			// DEFAULT (NULL) is an expression default, kept as written
			// (TYPO3's TEXT columns), for every type.
			if !col.NotNull && strings.HasPrefix(mysqlColumnTypeText(col), "timestamp") {
				line += " NULL" // MySQL spells out a nullable TIMESTAMP
			}
			line += " DEFAULT (NULL)"
		case strings.EqualFold(col.Default, "NULL") && mysqlNoDefaultType(col):
			// MySQL prints a nullable TEXT/BLOB without DEFAULT NULL.
		case col.Default != "":
			if !col.NotNull && !col.PrimaryKey && !containsFold(t.PrimaryKey, col.Name) && strings.HasPrefix(mysqlColumnTypeText(col), "timestamp") {
				line += " NULL" // MySQL spells out a nullable TIMESTAMP
			}
			line += " DEFAULT " + mysqlColumnDefaultText(col)
		case col.NoDefault:
			// ALTER COLUMN ... DROP DEFAULT: no default at all, as MySQL
			// writes it.
		case !col.NotNull && !col.PrimaryKey && !containsFold(t.PrimaryKey, col.Name) && !mysqlNoDefaultType(col):
			if strings.HasPrefix(mysqlColumnTypeText(col), "timestamp") {
				line += " NULL" // MySQL spells out a nullable TIMESTAMP
			}
			line += " DEFAULT NULL"
		}
		if col.OnUpdate != "" {
			line += " ON UPDATE " + mysqlTemporalFunction(col.OnUpdate)
		}
		if col.Comment != "" {
			line += " COMMENT " + mysqlCommentLiteral(col.Comment)
		}
		if col.Invisible {
			line += " /*!80023 INVISIBLE */"
		}
		lines = append(lines, line)
	}
	for _, k := range c.tableKeys(t) {
		switch {
		case k.name == "PRIMARY":
			lines = append(lines, "  PRIMARY KEY ("+keyPartsSQL(t, k.columns, k.options)+")")
		case k.unique:
			lines = append(lines, "  UNIQUE KEY "+mysqlQuote(k.name)+" ("+keyPartsSQL(t, k.columns, k.options)+")"+keyCommentSQL(k.comment)+keyVisibilitySQL(k))
		case k.fullText:
			line := "  FULLTEXT KEY " + mysqlQuote(k.name) + " (" + mysqlQuoteList(k.columns) + ")" + keyCommentSQL(k.comment)
			if k.parser != "" {
				line += " /*!50100 WITH PARSER " + mysqlQuote(k.parser) + " */ " // MySQL ends it with a space
			}
			lines = append(lines, line)
		case k.spatial:
			lines = append(lines, "  SPATIAL KEY "+mysqlQuote(k.name)+" ("+mysqlQuoteList(k.columns)+")"+keyCommentSQL(k.comment)+keyVisibilitySQL(k))
		default:
			lines = append(lines, "  KEY "+mysqlQuote(k.name)+" ("+keyPartsSQL(t, k.columns, k.options)+")"+keyCommentSQL(k.comment)+keyVisibilitySQL(k))
		}
	}
	// MySQL lists foreign keys by name.
	type namedFK struct {
		name string
		fk   ForeignKeyDef
	}
	fks := make([]namedFK, len(t.ForeignKeys))
	for i, fk := range t.ForeignKeys {
		fks[i] = namedFK{foreignKeyName(t, fk, i), fk}
	}
	sort.SliceStable(fks, func(a, b int) bool { return strings.ToLower(fks[a].name) < strings.ToLower(fks[b].name) })
	for _, nf := range fks {
		fk := nf.fk
		line := "  CONSTRAINT " + mysqlQuote(nf.name) + " FOREIGN KEY (" + mysqlQuoteListSpaced(fk.Columns) +
			") REFERENCES " + mysqlQuote(fk.ReferencedTable) + " (" + mysqlQuoteListSpaced(fk.ReferencedColumns) + ")"
		// MySQL omits NO ACTION (and an unspecified action) but prints
		// RESTRICT.
		if r := referentialRule(fk.OnDelete); r != "NO ACTION" {
			line += " ON DELETE " + r
		}
		if r := referentialRule(fk.OnUpdate); r != "NO ACTION" {
			line += " ON UPDATE " + r
		}
		lines = append(lines, line)
	}
	for _, chk := range checksByName(t) {
		line := "  CONSTRAINT " + mysqlQuote(chk.name) + " CHECK (" + mysqlGeneratedText(chk.clause) + ")"
		if chk.notEnforced {
			line += " /*!80016 NOT ENFORCED */"
		}
		lines = append(lines, line)
	}
	// AUTO_INCREMENT=n is the next value, once rows took one (MySQL; a
	// dump restores the counter with it).
	autoInc := ""
	for _, col := range t.Columns {
		if col.AutoIncrement {
			if next := atomic.LoadInt64(&t.AutoIncSeq) + 1; next > 1 {
				autoInc = " AUTO_INCREMENT=" + strconv.FormatInt(next, 10)
			}
			break
		}
	}
	out := "CREATE TABLE " + mysqlQuote(t.Name) + " (\n" + strings.Join(lines, ",\n") +
		"\n) ENGINE=InnoDB" + autoInc + " DEFAULT CHARSET=" + collationCharset(tableCollation(t))
	// MySQL 8 always names a utf8mb4 table's collation, others' only when
	// it is not the character set's default (DEFAULT CHARSET=utf8mb3).
	if cs := collationCharset(tableCollation(t)); cs == "utf8mb4" || tableCollation(t) != query.CharsetDefaultCollation(cs) {
		out += " COLLATE=" + tableCollation(t)
	}
	out += showCreateTableOptions(t)
	if t.Comment != "" {
		out += " COMMENT=" + mysqlCommentLiteral(t.Comment)
	}
	out += mysqlPartitionClause(t)
	return out, nil
}

// mysqlPartitionClause is SHOW CREATE TABLE's partitioning clause, as
// MySQL 8.4 writes it (a dump without it lost the partitioning).
func mysqlPartitionClause(t *TableDef) string {
	info := t.Partition
	if info == nil || len(info.Partitions) == 0 {
		return ""
	}
	kind := map[query.PartitionType]string{query.PartitionTypeRange: "RANGE", query.PartitionTypeList: "LIST",
		query.PartitionTypeHash: "HASH", query.PartitionTypeKey: "KEY"}[info.Type]
	if kind == "" {
		return ""
	}
	cols := info.Columns
	if len(cols) == 0 && info.Column != "" {
		cols = []string{info.Column}
	}
	if info.Linear {
		kind = "LINEAR " + kind
	}
	version, head := "50100", ""
	switch {
	case info.ColumnsForm:
		version, head = "50500", kind+"  COLUMNS("+strings.Join(cols, ",")+")"
	case info.Expr != "":
		head = kind + " (" + mysqlGeneratedText(info.Expr) + ")"
	case info.Type == query.PartitionTypeKey && info.Algorithm == 1:
		// MySQL writes KEY's column list unquoted; ALGORITHM = 2 is the
		// default and not shown.
		head = kind + " */ /*!50611 ALGORITHM = 1 */ /*!50100 (" + strings.Join(cols, ",") + ")"
	case info.Type == query.PartitionTypeKey:
		head = kind + " (" + strings.Join(cols, ",") + ")"
	case info.Column == "":
		head = kind + " ()"
	default:
		head = kind + " (" + mysqlQuote(info.Column) + ")"
	}
	out := "\n/*!" + version + " PARTITION BY " + head
	if info.NumParts > 0 && (info.Type == query.PartitionTypeHash || info.Type == query.PartitionTypeKey) {
		return out + "\nPARTITIONS " + strconv.Itoa(info.NumParts) + " */"
	}
	parts := make([]string, len(info.Partitions))
	for i, p := range info.Partitions {
		def := "PARTITION " + p.Name
		switch {
		case info.Type == query.PartitionTypeRange && len(p.Bounds) > 0:
			def += " VALUES LESS THAN (" + partitionBoundsText(p.Bounds) + ")"
		case info.Type == query.PartitionTypeRange && (p.IsMax || p.MaxValue == math.MaxInt64):
			if info.ColumnsForm {
				def += " VALUES LESS THAN (MAXVALUE)"
			} else {
				def += " VALUES LESS THAN MAXVALUE"
			}
		case info.Type == query.PartitionTypeRange && p.Bound != "":
			def += " VALUES LESS THAN (" + mysqlCommentLiteral(p.Bound) + ")"
		case info.Type == query.PartitionTypeRange:
			def += " VALUES LESS THAN (" + strconv.FormatInt(p.MaxValue, 10) + ")"
		case info.Type == query.PartitionTypeList:
			def += " VALUES IN (" + partitionListText(p.ListKeys, len(info.Columns) > 1) + ")"
		}
		// MySQL's option order (sql_partition.cc add_partition_options).
		if p.MaxRows != "" {
			def += " MAX_ROWS = " + p.MaxRows
		}
		if p.MinRows != "" {
			def += " MIN_ROWS = " + p.MinRows
		}
		if p.Comment != "" {
			def += " COMMENT = " + mysqlCommentLiteral(p.Comment)
		}
		parts[i] = def + " ENGINE = InnoDB"
	}
	return out + "\n(" + strings.Join(parts, ",\n ") + ") */"
}

// partitionListKeyText is one LIST key as MySQL writes it.
func partitionListKeyText(k string) string {
	switch {
	case k == "NULL":
		return "NULL"
	case strings.HasPrefix(k, "S:"):
		return mysqlCommentLiteral(k[2:])
	case len(k) > 2 && k[1] == ':':
		return k[2:]
	}
	return k
}

// partitionListText is a LIST partition's values as SHOW CREATE TABLE and
// PARTITION_DESCRIPTION write them: NULL first, tuples parenthesized.
func partitionListText(keys []string, tuples bool) string {
	var vals []string
	for _, k := range keys {
		if tuples {
			parts := strings.Split(k, "\x1f")
			for i := range parts {
				parts[i] = partitionListKeyText(parts[i])
			}
			vals = append(vals, "("+strings.Join(parts, ",")+")")
			continue
		}
		if k == "NULL" {
			vals = append([]string{"NULL"}, vals...) // MySQL lists NULL first
			continue
		}
		vals = append(vals, partitionListKeyText(k))
	}
	return strings.Join(vals, ",")
}

// partitionBoundsText is a RANGE COLUMNS tuple bound as MySQL writes it.
func partitionBoundsText(bounds []interface{}) string {
	parts := make([]string, len(bounds))
	for i, b := range bounds {
		switch v := b.(type) {
		case string:
			if v == maxValueBound {
				parts[i] = "MAXVALUE"
			} else {
				parts[i] = mysqlCommentLiteral(v)
			}
		case float64:
			parts[i] = strconv.FormatFloat(v, 'f', -1, 64)
		default:
			parts[i] = fmt.Sprint(v)
		}
	}
	return strings.Join(parts, ",")
}

// mysqlCommentLiteral quotes a comment as SHOW CREATE TABLE writes it:
// single quotes doubled, backslashes escaped.
func mysqlCommentLiteral(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, "'", "''").Replace(s) + "'"
}

// viewBodyPattern finds the SELECT of a stored CREATE VIEW statement.
var viewBodyPattern = regexp.MustCompile(`(?is)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:ALGORITHM\s*=\s*\w+\s+)?(?:DEFINER\s*=\s*\S+\s+)?(?:SQL\s+SECURITY\s+\w+\s+)?(?:TEMP(?:ORARY)?\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:` + "`[^`]*`" + `|"[^"]*"|[^\s(]+)\s*(\([^)]*\))?\s*AS\s+(.*?)\s*;?\s*$`)

// MySQLCreateView returns SHOW CREATE VIEW's text for a view, and false
// when name is not a view.
func (c *Catalog) MySQLCreateView(name string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	stmt, ok := c.views[name]
	if !ok {
		for n, s := range c.views {
			if strings.EqualFold(n, name) {
				name, stmt, ok = n, s, true
				break
			}
		}
	}
	if !ok {
		return "", false
	}
	columns, body := "", selectStmtToSQL(stmt)
	if m := viewBodyPattern.FindStringSubmatch(c.viewSQL[name]); m != nil {
		columns, body = m[1], m[2]
	}
	if text, ok := c.mysqlViewDefinitionLocked(name, ""); ok {
		body = text // MySQL's canonical form (catalog_view_definition.go)
	}
	if columns != "" {
		columns = viewColumnListSQL(columns) + " "
	}
	check := ""
	if viewCheckOptionRe.MatchString(c.viewSQL[name]) {
		if viewLocalCheckOptionRe.MatchString(c.viewSQL[name]) {
			check = " WITH LOCAL CHECK OPTION"
		} else {
			check = " WITH CASCADED CHECK OPTION"
		}
	}
	return "CREATE ALGORITHM=" + viewAlgorithm(c.viewSQL[name]) + " DEFINER=`root`@`localhost` SQL SECURITY " + viewSecurity(c.viewSQL[name]) + " VIEW " +
		mysqlQuote(name) + " " + columns + "AS " + body + check, true
}

// catalogEpoch stands in for creation times the catalog does not keep.
const catalogEpoch = "1970-01-01 00:00:01"

type triggerDefinition struct {
	name, table, event, timing, body, sql string
	created                               int64  // Unix nanoseconds, 0 when unknown
	sqlMode                               string // creation sql_mode (storedSQLMode)
}

// triggerBodyPattern finds the action of a CREATE TRIGGER statement.
// (A FOLLOWS/PRECEDES clause is not part of it.)
var triggerBodyPattern = regexp.MustCompile(`(?is)\bFOR\s+EACH\s+ROW\s+(?:(?:FOLLOWS|PRECEDES)\s+(?:` + "`[^`]*`" + `|\S+)\s+)?(.*?)\s*;?\s*$`)

// triggerDefinitions lists the triggers on tables the session may see, by
// table then name.
func (c *Catalog) triggerDefinitions() []triggerDefinition {
	visible := map[string]bool{}
	for _, t := range c.sortedTables() {
		visible[toLowerFast(t.Name)] = true
	}
	var out []triggerDefinition
	for name, tr := range c.triggers {
		if !visible[toLowerFast(tr.Table)] {
			continue
		}
		sql := c.triggerSQL[name]
		body := sql
		if m := triggerBodyPattern.FindStringSubmatch(sql); m != nil {
			body = m[1]
		}
		timing := strings.ToUpper(tr.Time)
		if timing == "" {
			timing = "BEFORE"
		}
		out = append(out, triggerDefinition{name: name, table: tr.Table, event: strings.ToUpper(tr.Event),
			timing: timing, body: body, sql: sql, created: c.triggerCreated[name], sqlMode: storedSQLMode(tr.SQLMode)})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].table != out[j].table {
			return out[i].table < out[j].table
		}
		return out[i].name < out[j].name
	})
	return out
}

type routineDefinition struct {
	key                            string // the routine's key in c.procedures
	name, body, sql, kind, returns string
	created                        int64  // Unix seconds, 0 when unknown
	sqlMode                        string // creation sql_mode (storedSQLMode)
}

// storedSQLMode is the sql_mode a routine or trigger reports: the one it
// was created with, else (no stored mode: created without a session or
// before modes were kept) MySQL 8.4's default, as such definitions always
// reported.
func storedSQLMode(mode *string) string {
	if mode != nil {
		return *mode
	}
	return DefaultSQLMode
}

// TriggerSQLMode is the sql_mode SHOW CREATE TRIGGER reports for the
// trigger named name (any case).
func (c *Catalog) TriggerSQLMode(name string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for n, tr := range c.triggers {
		if tr != nil && strings.EqualFold(n, name) {
			return storedSQLMode(tr.SQLMode)
		}
	}
	return DefaultSQLMode
}

// RoutineSQLMode is the sql_mode SHOW CREATE PROCEDURE/FUNCTION reports
// for the routine of key (RoutineKey; any case).
func (c *Catalog) RoutineSQLMode(key string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for n, stmt := range c.procedures {
		if stmt != nil && strings.EqualFold(n, key) {
			return storedSQLMode(stmt.SQLMode)
		}
	}
	return DefaultSQLMode
}

// functionReturnBody finds a single-statement function's RETURN
// expression (RETURNS does not match: a word boundary must follow).
var functionReturnBody = regexp.MustCompile(`(?is)\bRETURN\b(.*)$`)

// procedureHeadPattern finds a CREATE PROCEDURE statement up to its
// parameter list's opening parenthesis.
var procedureHeadPattern = regexp.MustCompile(`(?is)^\s*CREATE\s+(?:DEFINER\s*=\s*\S+\s+)?(?:AGGREGATE\s+)?(?:PROCEDURE|FUNCTION)\s+(?:IF\s+NOT\s+EXISTS\s+)?[^(\s]+\s*\(`)

// functionReturnsClause is a stored function's RETURNS type with its
// attributes.
var functionReturnsClause = regexp.MustCompile(`(?is)^\s*RETURNS\s+\w+(?:\s+(?:PRECISION|VARYING))?(?:\s*\([^)]*\))?(?:\s+(?:UNSIGNED|SIGNED|ZEROFILL|BINARY|CHARSET\s+\w+|CHARACTER\s+SET\s+\w+|COLLATE\s+\w+))*`)

// routineCharacteristic is one characteristic before a routine's body.
var routineCharacteristic = regexp.MustCompile(`(?is)^\s*(?:COMMENT\s+'(?:[^'\\]|\\.|'')*'|LANGUAGE\s+SQL|NOT\s+DETERMINISTIC|DETERMINISTIC|CONTAINS\s+SQL|NO\s+SQL|READS\s+SQL\s+DATA|MODIFIES\s+SQL\s+DATA|SQL\s+SECURITY\s+(?:DEFINER|INVOKER))`)

// procedureBody is a CREATE PROCEDURE or FUNCTION statement's body as
// MySQL keeps it for ROUTINE_DEFINITION: after the parameter list
// (parentheses balanced, so VARCHAR(10) does not end it), a function's
// RETURNS type and the characteristics.
func procedureBody(sql string) (string, bool) {
	loc := procedureHeadPattern.FindStringIndex(sql)
	if loc == nil {
		return "", false
	}
	depth, i := 1, loc[1]
	for ; i < len(sql) && depth > 0; i++ {
		switch c := sql[i]; c {
		case '(':
			depth++
		case ')':
			depth--
		case '\'', '"', '`':
			for i++; i < len(sql) && sql[i] != c; i++ {
				if sql[i] == '\\' && c != '`' {
					i++
				}
			}
		}
	}
	if depth > 0 {
		return "", false
	}
	rest := sql[i:]
	if loc := functionReturnsClause.FindStringIndex(rest); loc != nil {
		rest = rest[loc[1]:] // a function's RETURNS type
	}
	for {
		loc := routineCharacteristic.FindStringIndex(rest)
		if loc == nil {
			break
		}
		rest = rest[loc[1]:]
	}
	return strings.TrimRight(strings.TrimSpace(rest), "; \t\r\n"), true
}

// routineDefinitions lists the stored procedures by name.
func (c *Catalog) routineDefinitions() []routineDefinition {
	var out []routineDefinition
	for name, stmt := range c.procedures {
		sql := c.procedureSQL[name]
		body := sql
		if stmt != nil && stmt.IsFunction {
			fbody := "RETURN " + exprToSQL(stmt.Return)
			if b, ok := procedureBody(sql); ok {
				fbody = b // as written, as MySQL keeps it
			} else if m := functionReturnBody.FindStringSubmatch(sql); stmt.Return != nil && m != nil {
				fbody = "RETURN " + strings.TrimRight(strings.TrimSpace(m[1]), ";")
			} else if stmt.Return == nil {
				fbody = sql
				if i := strings.Index(strings.ToUpper(sql), "BEGIN"); i >= 0 {
					fbody = strings.TrimRight(strings.TrimSpace(sql[i:]), ";")
				}
			}
			out = append(out, routineDefinition{key: name, name: stmt.Name, body: fbody, sql: sql,
				kind: "FUNCTION", returns: strings.ToLower(stmt.ReturnType), created: c.routineCreated[name], sqlMode: storedSQLMode(stmt.SQLMode)})
			continue
		}
		if b, ok := procedureBody(sql); ok {
			body = b
		}
		mode := DefaultSQLMode
		if stmt != nil {
			mode = storedSQLMode(stmt.SQLMode)
		}
		out = append(out, routineDefinition{key: name, name: name, body: body, sql: sql, kind: "PROCEDURE", created: c.routineCreated[name], sqlMode: mode})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// TriggerCreateSQL returns a trigger's CREATE TRIGGER statement and table.
func (c *Catalog) TriggerCreateSQL(name string) (sql string, ok bool) {
	sql, _, ok = c.TriggerCreateInfo(name)
	return sql, ok
}

// TriggerCreateInfo returns a trigger's CREATE TRIGGER statement and its
// creation time as SHOW CREATE TRIGGER's Created ("" when unknown).
func (c *Catalog) TriggerCreateInfo(name string) (sql, created string, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, tr := range c.triggerDefinitions() {
		if strings.EqualFold(tr.name, name) {
			if tr.created > 0 {
				created = time.Unix(0, tr.created).UTC().Format("2006-01-02 15:04:05.00")
			}
			// MySQL's form: definer, quoted names, the body as written
			// (without FOLLOWS/PRECEDES, which only placed the trigger).
			sql = "CREATE DEFINER=`root`@`localhost` TRIGGER " + mysqlQuote(tr.name) + " " +
				tr.timing + " " + tr.event + " ON " + mysqlQuote(tr.table) + " FOR EACH ROW " + tr.body
			return sql, created, true
		}
	}
	return "", "", false
}

// ProcedureCreateSQL returns a procedure's CREATE PROCEDURE statement.
func (c *Catalog) ProcedureCreateSQL(name string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for n, stmt := range c.procedures {
		if strings.EqualFold(n, name) {
			return mysqlRoutineCreateSQL(stmt, c.procedureSQL[n]), true
		}
	}
	return "", false
}

// mysqlRoutineCreateSQL is SHOW CREATE PROCEDURE/FUNCTION's text in
// MySQL's form (sp_head's show_create_routine): the definer, the quoted
// name, the parameters as written, RETURNS in the canonical type with
// its character set, one line per characteristic that is not the default,
// then the body as written. sql is the stored text, returned when its
// parts cannot be found.
func mysqlRoutineCreateSQL(stmt *query.CreateProcedureStmt, sql string) string {
	if stmt == nil || stmt.BodyText == "" {
		parsed, err := query.Parse(sql)
		if err != nil {
			return sql
		}
		if stmt, _ = parsed.(*query.CreateProcedureStmt); stmt == nil || stmt.BodyText == "" {
			return sql
		}
	}
	var b strings.Builder
	b.WriteString("CREATE DEFINER=`root`@`localhost` ")
	if stmt.IsFunction {
		b.WriteString("FUNCTION ")
	} else {
		b.WriteString("PROCEDURE ")
	}
	b.WriteString(mysqlQuote(stmt.Name))
	b.WriteString("(" + stmt.ParamText + ")")
	if stmt.IsFunction {
		b.WriteString(" RETURNS " + mysqlRoutineReturnType(stmt.ReturnType))
	}
	b.WriteString("\n")
	deterministic, access := routineCharacteristics(sql)
	comment, security := routineCommentSecurity(sql)
	if access != "CONTAINS SQL" {
		b.WriteString("    " + access + "\n")
	}
	if deterministic == "YES" {
		b.WriteString("    DETERMINISTIC\n")
	}
	if security == "INVOKER" {
		b.WriteString("    SQL SECURITY INVOKER\n")
	}
	if comment != "" {
		b.WriteString("    COMMENT '" + strings.ReplaceAll(strings.ReplaceAll(comment, "\\", "\\\\"), "'", "''") + "'\n")
	}
	b.WriteString(stmt.BodyText)
	return b.String()
}

// mysqlRoutineReturnType is a RETURNS type as MySQL prints it: the
// canonical type, CHARSET for character types (the default utf8mb4 when
// none was written) and COLLATE when one was.
func mysqlRoutineReturnType(typeText string) string {
	charset, collation := "", ""
	for _, m := range routineTypeCharset.FindAllStringSubmatch(typeText, -1) {
		if strings.EqualFold(m[1], "COLLATE") {
			collation = strings.ToLower(m[2])
		} else {
			charset = strings.ToLower(m[2])
		}
	}
	base := strings.TrimSpace(routineTypeCharset.ReplaceAllString(typeText, ""))
	if up := strings.ToUpper(base); strings.Contains(up, "ZEROFILL") && !strings.Contains(up, "UNSIGNED") {
		i := strings.Index(up, "ZEROFILL")
		base = base[:i] + "UNSIGNED " + base[i:] // ZEROFILL implies UNSIGNED
	}
	d, ok := mysqlDeclaredColumnType(base)
	if !ok {
		return strings.ToLower(typeText)
	}
	out := d.columnType
	if d.charLen != nil && !binaryDataType(d.dataType) {
		if charset == "" && collation != "" {
			charset = collationCharset(normalizeCollation(collation))
		}
		if charset == "" {
			charset = "utf8mb4"
		}
		out += " CHARSET " + charset
		if collation != "" {
			out += " COLLATE " + collation
		}
	}
	return out
}

// sortedRoutines lists the stored procedures and functions by name.
func (c *Catalog) sortedRoutines() []*query.CreateProcedureStmt {
	keys := make([]string, 0, len(c.procedures))
	for k, stmt := range c.procedures {
		if stmt != nil {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]*query.CreateProcedureStmt, len(keys))
	for i, k := range keys {
		out[i] = c.procedures[k]
	}
	return out
}

// keyVisibilitySQL is an INVISIBLE key's version comment, as MySQL 8
// writes it, or "".
func keyVisibilitySQL(k tableKey) string {
	if k.invisible {
		return " /*!80000 INVISIBLE */"
	}
	return ""
}

// keyCommentSQL is a key's " COMMENT 'text'" clause, or "".
func keyCommentSQL(comment string) string {
	if comment == "" {
		return ""
	}
	return " COMMENT '" + strings.ReplaceAll(strings.ReplaceAll(comment, `\`, `\\`), "'", "''") + "'"
}

// columnCollationSQL is the CHARACTER SET / COLLATE text SHOW CREATE TABLE
// writes after a text column's type, by MySQL 8's rule: CHARACTER SET when
// the collation was declared (or differs from the table's, for columns
// of older tables, which do not record it), COLLATE then or when the
// collation is not its character set's default (so a utf8mb4_unicode_ci
// table lists it on every text column). Inherited utf8mb4_bin, the
// engine's default, is left to the table line.
func columnCollationSQL(t *TableDef, col *ColumnDef) string {
	collation := col.Collation
	if collation == "" {
		collation = tableCollation(t)
	}
	if !col.ExplicitCollation && collation == DefaultCollation && tableCollation(t) == DefaultCollation {
		// The engine's default (utf8mb4_bin), which the table line
		// states: a dump of a table created without COLLATE reloads
		// with COLLATE=utf8mb4_bin and must show the same text.
		return ""
	}
	if col.Collation == "" && !columnTakesCollation(col) {
		return ""
	}
	charset, _, _ := strings.Cut(collation, "_")
	explicit := col.ExplicitCollation || collation != tableCollation(t)
	out := ""
	if explicit {
		out = " CHARACTER SET " + charset
	}
	if explicit || collation != query.CharsetDefaultCollation(charset) {
		out += " COLLATE " + collation
	}
	return out
}
