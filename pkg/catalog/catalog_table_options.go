package catalog

import (
	"fmt"
	"strconv"
	"strings"
)

// Table options MySQL echoes but storage does not use: CREATE TABLE and
// ALTER TABLE keep them (TableDef.Options; ROW_FORMAT is TableDef.RowFormat)
// and SHOW CREATE TABLE and information_schema.TABLES.CREATE_OPTIONS write
// them back, each in MySQL's order, leaving out zeros and DEFAULT, so a
// dump keeps them (only ROW_FORMAT was kept, and only by CREATE TABLE).

// showCreateOptionOrder is the order of store_create_info.
var showCreateOptionOrder = []string{"MIN_ROWS", "MAX_ROWS", "AVG_ROW_LENGTH", "PACK_KEYS",
	"STATS_PERSISTENT", "STATS_AUTO_RECALC", "STATS_SAMPLE_PAGES", "CHECKSUM", "DELAY_KEY_WRITE",
	"ROW_FORMAT", "KEY_BLOCK_SIZE", "COMPRESSION"}

// createOptionsOrder is the order of information_schema.TABLES.CREATE_OPTIONS.
var createOptionsOrder = []string{"MAX_ROWS", "MIN_ROWS", "AVG_ROW_LENGTH", "ROW_FORMAT",
	"KEY_BLOCK_SIZE", "STATS_SAMPLE_PAGES", "STATS_AUTO_RECALC", "COMPRESSION",
	"STATS_PERSISTENT", "PACK_KEYS", "CHECKSUM", "DELAY_KEY_WRITE"}

// savedTableOptions is what an ALTER TABLE's undo restores.
type savedTableOptions struct {
	rowFormat string
	options   map[string]string
}

func cloneTableOptions(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// setTableOptions applies options (ROW_FORMAT aside) to m: "" removes one.
func setTableOptions(m map[string]string, options map[string]string) map[string]string {
	for k, v := range options {
		if k == "ROW_FORMAT" {
			continue
		}
		if v == "" {
			delete(m, k)
			continue
		}
		if m == nil {
			m = map[string]string{}
		}
		m[k] = v
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

// tableOptionValue is the value MySQL shows for option name of t; ok is
// false when it shows none (unset, zero or DEFAULT).
func tableOptionValue(t *TableDef, name string) (string, bool) {
	if name == "ROW_FORMAT" {
		return t.RowFormat, t.RowFormat != "" && t.RowFormat != "DEFAULT"
	}
	v := t.Options[name]
	switch name {
	case "COMPRESSION":
		return v, v != ""
	case "PACK_KEYS", "STATS_PERSISTENT", "STATS_AUTO_RECALC":
		return v, v != ""
	case "CHECKSUM", "DELAY_KEY_WRITE":
		return "1", v != "" && v != "0"
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil || n == 0 {
		return "", false
	}
	return strconv.FormatUint(n, 10), true
}

// showCreateTableOptions is the options part of SHOW CREATE TABLE.
func showCreateTableOptions(t *TableDef) string {
	var b strings.Builder
	for _, name := range showCreateOptionOrder {
		v, ok := tableOptionValue(t, name)
		if !ok && name == "ROW_FORMAT" && showCreateTableVerbose() {
			// show_create_table_verbosity shows InnoDB's row format when
			// none was given.
			v, ok = "DYNAMIC", true
		}
		if !ok {
			continue
		}
		if name == "COMPRESSION" {
			v = "'" + strings.ReplaceAll(v, "'", "''") + "'"
		}
		b.WriteString(" " + name + "=" + v)
	}
	return b.String()
}

// showCreateTableVerbose reports the bound session's
// show_create_table_verbosity.
func showCreateTableVerbose() bool {
	if r, ok := boundUserVariables().(SessionVariableReader); ok {
		if v, ok := r.SessionSystemVariable("show_create_table_verbosity"); ok {
			return fmt.Sprint(v) == "1"
		}
	}
	return false
}

// tableCreateOptions is information_schema.TABLES.CREATE_OPTIONS.
func tableCreateOptions(t *TableDef) string {
	var parts []string
	for _, name := range createOptionsOrder {
		v, ok := tableOptionValue(t, name)
		if !ok {
			continue
		}
		switch name {
		case "KEY_BLOCK_SIZE":
			parts = append(parts, name+"="+v)
		case "COMPRESSION":
			parts = append(parts, name+"=\""+v+"\"")
		default:
			parts = append(parts, strings.ToLower(name)+"="+v)
		}
	}
	return strings.Join(parts, " ")
}
