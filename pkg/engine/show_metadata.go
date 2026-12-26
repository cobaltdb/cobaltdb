package engine

import "strings"

// withShowMetadata gives a SHOW statement's rows the column metadata
// MySQL 8.4 sends with them: spec lists each column's declared type (a
// Rows.ColumnTypeHints hint; "NULL" for MySQL's NULL type, "" for none)
// with a "!" suffix when the column is NOT NULL. SHOW INDEX sent
// Seq_in_index as a nullable BIGINT where MySQL sends an INT UNSIGNED NOT
// NULL, and every SHOW CREATE column as nullable.
func withShowMetadata(r *Rows, spec ...string) *Rows {
	if r == nil || len(spec) != len(r.columns) {
		return r
	}
	types := make([]string, len(spec))
	origins := make([]ColumnOrigin, len(spec))
	var nulls []bool
	for i, s := range spec {
		notNull := strings.HasSuffix(s, "!")
		s = strings.TrimSuffix(s, "!")
		if s == "NULL" {
			if nulls == nil {
				nulls = make([]bool, len(spec))
			}
			nulls[i], s = true, ""
		}
		types[i] = s
		origins[i] = ColumnOrigin{NotNull: notNull, Expression: true}
	}
	r.declTypes, r.nullItems, r.origins, r.originsFn = types, nulls, origins, nil
	return r
}

// showCreateSpec is the metadata of a SHOW CREATE result: a name, then
// statement texts and character set names, all NOT NULL but the routine
// and trigger bodies (MySQL's "Create Procedure" may be NULL).
func showCreateSpec(columns []string) []string {
	spec := make([]string, len(columns))
	for i, c := range columns {
		switch c {
		case "Create Procedure", "Create Function", "SQL Original Statement":
			spec[i] = "VARCHAR(1024)"
		case "Created":
			spec[i] = "TIMESTAMP(2)!"
		default:
			if i == 0 {
				spec[i] = "VARCHAR(64)!"
			} else {
				spec[i] = "VARCHAR(1024)!"
			}
		}
	}
	return spec
}

// withShowCreateMetadata is withShowMetadata for a SHOW CREATE result.
func withShowCreateMetadata(r *Rows) *Rows {
	return withShowMetadata(r, showCreateSpec(r.columns)...)
}

// overrideShowColumns gives named columns of a SHOW result run over
// information_schema the metadata MySQL's SHOW sends for them, which can
// differ from the information_schema column's (SHOW FULL COLUMNS sends
// Comment as TEXT, COLUMNS.COLUMN_COMMENT is a VARCHAR). spec maps a
// column name to a withShowMetadata entry.
func overrideShowColumns(r *Rows, spec map[string]string) {
	if r == nil || len(r.columns) == 0 {
		return
	}
	origins := r.ColumnOrigins()
	if len(origins) != len(r.columns) {
		origins = make([]ColumnOrigin, len(r.columns))
	} else {
		origins = append([]ColumnOrigin(nil), origins...)
	}
	types := make([]string, len(r.columns))
	copy(types, r.declTypes)
	for i, c := range r.columns {
		s, ok := spec[c]
		if !ok {
			continue
		}
		origins[i].NotNull = strings.HasSuffix(s, "!")
		origins[i].Expression = true
		types[i] = strings.TrimSuffix(s, "!")
	}
	r.declTypes, r.origins, r.originsFn = types, origins, nil
}

// showColumnOverrides are overrideShowColumns' specs per SHOW kind.
var showColumnOverrides = map[string]map[string]string{
	"COLUMNS":      {"Comment": "TEXT!"},
	"TABLE STATUS": {"Version": "INT", "Comment": "TEXT"},
	"VARIABLES":    {"Variable_name": "VARCHAR(64)!"},
	"STATUS":       {"Variable_name": "VARCHAR(64)!"},
}

// NewShowRows is NewRows with withShowMetadata's column metadata, for
// SHOW results the protocol servers build themselves (SHOW PROCESSLIST).
func NewShowRows(columns []string, rows [][]interface{}, spec ...string) *Rows {
	return withShowMetadata(NewRows(columns, rows), spec...)
}

// ProcesslistColumns are SHOW PROCESSLIST's columns and ProcesslistSpec
// their metadata (withShowMetadata); SHOW FULL PROCESSLIST sends Info as
// a LONGTEXT.
var (
	ProcesslistColumns = []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}
	processlistSpec    = []string{"BIGINT!", "VARCHAR(32)!", "VARCHAR(255)!", "VARCHAR(64)", "VARCHAR(16)!", "INT!", "VARCHAR(30)", "VARCHAR(100)"}
)

// ProcesslistSpec is the metadata of SHOW [FULL] PROCESSLIST's columns.
func ProcesslistSpec(full bool) []string {
	spec := append([]string(nil), processlistSpec...)
	if full {
		spec[len(spec)-1] = "LONGTEXT"
	}
	return spec
}
