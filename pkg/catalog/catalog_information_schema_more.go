package catalog

import (
	"reflect"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// More information_schema tables MySQL 8.4 has, with what is true here:
// the *_EXTENSIONS tables list every table, column, index and database
// with no engine attributes (CobaltDB takes none), VIEW_ROUTINE_USAGE the
// stored functions views call, USER_ATTRIBUTES the accounts (no
// attributes), INNODB_FT_DEFAULT_STOPWORD the full-text stopwords; roles,
// profiling and optimizer traces do not exist, so their tables are empty.
// Tools read them (MySQL Shell's dump utility, GUI clients' schema
// pages); a missing table failed them with 1146.

// informationSchemaMoreTables are the tables informationSchemaMoreResult
// serves, listed in information_schema.TABLES.
var informationSchemaMoreTables = []string{
	"administrable_role_authorizations", "applicable_roles", "columns_extensions", "enabled_roles",
	"innodb_ft_default_stopword", "optimizer_trace", "profiling", "role_column_grants",
	"role_routine_grants", "role_table_grants", "schemata_extensions", "table_constraints_extensions",
	"tables_extensions", "user_attributes", "view_routine_usage",
}

// innodbDefaultStopwords is INNODB_FT_DEFAULT_STOPWORD in MySQL's order
// ("the" twice, as MySQL lists it).
var innodbDefaultStopwords = []string{
	"a", "about", "an", "are", "as", "at", "be", "by", "com", "de", "en", "for", "from", "how", "i", "in",
	"is", "it", "la", "of", "on", "or", "that", "the", "this", "to", "was", "what", "when", "where", "who",
	"will", "with", "und", "the", "www",
}

// informationSchemaMoreResult builds one of informationSchemaMoreTables;
// ok is false for another name.
func (c *Catalog) informationSchemaMoreResult(table, schema string, only map[string]bool) (*cteResultSet, bool, error) {
	rs := &cteResultSet{}
	add := func(row ...interface{}) { rs.rows = append(rs.rows, row) }
	switch table {
	case "tables_extensions":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "ENGINE_ATTRIBUTE", "SECONDARY_ENGINE_ATTRIBUTE"}
		tables, err := c.informationSchemaResult("tables", schema, only)
		if err != nil {
			return nil, true, err
		}
		for _, r := range tables.rows {
			add(r[0], r[1], r[2], nil, nil)
		}
	case "columns_extensions":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ENGINE_ATTRIBUTE", "SECONDARY_ENGINE_ATTRIBUTE"}
		cols, err := c.informationSchemaResult("columns", schema, only)
		if err != nil {
			return nil, true, err
		}
		for _, r := range cols.rows {
			add(r[0], r[1], r[2], r[3], nil, nil)
		}
	case "table_constraints_extensions":
		// One row per index, as InnoDB keeps the attributes on indexes:
		// PRIMARY, UNIQUE, plain and full-text keys alike, and no CHECK.
		rs.columns = []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_NAME", "ENGINE_ATTRIBUTE", "SECONDARY_ENGINE_ATTRIBUTE"}
		stats, err := c.informationSchemaResult("statistics", schema, only)
		if err != nil {
			return nil, true, err
		}
		tableIdx, indexIdx := columnIndex(stats.columns, "TABLE_NAME"), columnIndex(stats.columns, "INDEX_NAME")
		seen := map[string]bool{}
		for _, r := range stats.rows {
			tableName, _ := r[tableIdx].(string)
			indexName, _ := r[indexIdx].(string)
			if key := tableName + "\x00" + indexName; !seen[key] {
				seen[key] = true
				add(informationSchemaCatalog, schema, indexName, tableName, nil, nil)
			}
		}
	case "schemata_extensions":
		rs.columns = []string{"CATALOG_NAME", "SCHEMA_NAME", "OPTIONS"}
		for _, name := range c.databaseNamesLocked(schema) {
			add(informationSchemaCatalog, name, "")
		}
	case "view_routine_usage":
		rs.columns = []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "SPECIFIC_CATALOG", "SPECIFIC_SCHEMA", "SPECIFIC_NAME"}
		for _, name := range c.sortedViewNames() {
			view := c.views[name]
			if view == nil {
				continue
			}
			for _, fn := range c.storedFunctionsCalled(view) {
				add(informationSchemaCatalog, schema, name, informationSchemaCatalog, schema, fn)
			}
		}
	case "user_attributes":
		rs.columns = []string{"USER", "HOST", "ATTRIBUTE"}
		for _, user := range c.visibleAccounts() {
			add(user, "%", nil)
		}
	case "innodb_ft_default_stopword":
		rs.columns = []string{"value"}
		for _, w := range innodbDefaultStopwords {
			add(w)
		}
	case "applicable_roles", "administrable_role_authorizations":
		rs.columns = []string{"USER", "HOST", "GRANTEE", "GRANTEE_HOST", "ROLE_NAME", "ROLE_HOST", "IS_GRANTABLE", "IS_DEFAULT", "IS_MANDATORY"}
	case "enabled_roles":
		rs.columns = []string{"ROLE_NAME", "ROLE_HOST", "IS_DEFAULT", "IS_MANDATORY"}
	case "role_column_grants":
		rs.columns = []string{"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
	case "role_routine_grants":
		rs.columns = []string{"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "SPECIFIC_CATALOG", "SPECIFIC_SCHEMA", "SPECIFIC_NAME", "ROUTINE_CATALOG", "ROUTINE_SCHEMA", "ROUTINE_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
	case "role_table_grants":
		rs.columns = []string{"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
	case "profiling":
		rs.columns = []string{"QUERY_ID", "SEQ", "STATE", "DURATION", "CPU_USER", "CPU_SYSTEM", "CONTEXT_VOLUNTARY",
			"CONTEXT_INVOLUNTARY", "BLOCK_OPS_IN", "BLOCK_OPS_OUT", "MESSAGES_SENT", "MESSAGES_RECEIVED",
			"PAGE_FAULTS_MAJOR", "PAGE_FAULTS_MINOR", "SWAPS", "SOURCE_FUNCTION", "SOURCE_FILE", "SOURCE_LINE"}
	case "optimizer_trace":
		rs.columns = []string{"QUERY", "TRACE", "MISSING_BYTES_BEYOND_MAX_MEM_SIZE", "INSUFFICIENT_PRIVILEGES"}
	default:
		if rs, ok := c.innodbTableResult(table, schema, c.sortedTables()); ok {
			return rs, true, nil
		}
		return nil, false, nil
	}
	return rs, true, nil
}

func columnIndex(columns []string, name string) int {
	for i, c := range columns {
		if c == name {
			return i
		}
	}
	return -1
}

// storedFunctionsCalled names the stored functions node calls, sorted
// and each once, as the functions' own names.
func (c *Catalog) storedFunctionsCalled(node interface{}) []string {
	found := map[string]string{}
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			if fc, ok := v.Interface().(*query.FunctionCall); ok {
				if _, builtin := scalarFunctionHandlers[strings.ToUpper(fc.Name)]; !builtin {
					if fn := c.storedFunction(fc.Name); fn != nil {
						found[strings.ToLower(fn.Name)] = fn.Name
					}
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
		case reflect.Map:
			for _, k := range v.MapKeys() {
				walk(v.MapIndex(k))
			}
		}
	}
	walk(reflect.ValueOf(node))
	names := make([]string, 0, len(found))
	for _, n := range found {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// visibleAccounts are the account names a session sees in
// USER_ATTRIBUTES: every account for a user holding CREATE USER (or
// without a session user), else its own, as in MySQL.
func (c *Catalog) visibleAccounts() []string {
	var accounts []string
	if fn := c.AccountLister(); fn != nil {
		accounts = append(accounts, fn()...)
	}
	sort.Strings(accounts)
	current := ""
	if v, ok := boundSessionValue("current_user"); ok && v != nil {
		current, _ = toString(v)
		current = strings.TrimSuffix(current, "@%")
	}
	if current == "" {
		return accounts
	}
	if l := c.privileges.Load(); l != nil && l.fn != nil {
		for _, g := range l.fn() {
			if g.User == current && g.Schema == "" && g.Table == "" && g.Privilege == "CREATE USER" {
				return accounts
			}
		}
	}
	for _, a := range accounts {
		if a == current {
			return []string{a}
		}
	}
	return nil
}
