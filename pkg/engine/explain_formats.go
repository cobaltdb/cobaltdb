package engine

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// EXPLAIN FORMAT=JSON and FORMAT=TREE (and EXPLAIN ANALYZE, which MySQL
// prints as a tree) answered with the traditional table, which DBeaver's
// and Workbench's visual plans could not read. Both are built from the
// traditional rows (mysqlExplain): MySQL's JSON layout (query_block,
// table or nested_loop, cost_info) and tree lines (Table scan, Index
// lookup, Nested loop inner join). Costs are estimates from the row
// counts, as MySQL's are; the tree names the access path and key, not the
// lookup values, which the traditional rows do not carry.

// Traditional row columns (mysqlExplainColumns).
const (
	exID = iota
	exSelectType
	exTable
	exPartitions
	exType
	exPossibleKeys
	exKey
	exKeyLen
	exRef
	exRows
	exFiltered
	exExtra
)

// explainCost is a table's estimated costs: reading rows (0.25 each) and
// evaluating them (0.10 each), summed along the join.
type explainCost struct{ read, eval, prefix float64 }

func explainRowCount(row []interface{}) int64 {
	if n, ok := row[exRows].(int64); ok && n > 0 {
		return n
	}
	return 1
}

func explainText(v interface{}) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

// explainBlocks groups the traditional rows by select id, in order.
func explainBlocks(rows [][]interface{}) [][][]interface{} {
	var blocks [][][]interface{}
	var last interface{}
	for _, r := range rows {
		if len(blocks) == 0 || r[exID] != last {
			blocks = append(blocks, nil)
			last = r[exID]
		}
		blocks[len(blocks)-1] = append(blocks[len(blocks)-1], r)
	}
	return blocks
}

func explainCosts(block [][]interface{}) []explainCost {
	costs := make([]explainCost, len(block))
	prefix, outer := 0.0, 1.0
	for i, r := range block {
		n := float64(explainRowCount(r))
		read, eval := outer*n*0.25, outer*n*0.10
		prefix += read + eval
		costs[i] = explainCost{read, eval, prefix}
		outer *= n
	}
	return costs
}

func costText(f float64) string { return strconv.FormatFloat(f, 'f', 2, 64) }

// jsonNode is an ordered JSON object.
type jsonNode []jsonField

type jsonField struct {
	key   string
	value interface{}
}

func writeExplainJSON(b *strings.Builder, v interface{}, indent int) {
	pad := strings.Repeat("  ", indent)
	switch x := v.(type) {
	case jsonNode:
		b.WriteString("{\n")
		for i, f := range x {
			b.WriteString(pad + "  " + strconv.Quote(f.key) + ": ")
			writeExplainJSON(b, f.value, indent+1)
			if i < len(x)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		b.WriteString(pad + "}")
	case []interface{}:
		b.WriteString("[\n")
		for i, e := range x {
			b.WriteString(pad + "  ")
			writeExplainJSON(b, e, indent+1)
			if i < len(x)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		b.WriteString(pad + "]")
	case string:
		b.WriteString(strconv.Quote(x))
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case int64:
		b.WriteString(strconv.FormatInt(x, 10))
	default:
		b.WriteString(strconv.Quote(fmt.Sprint(x)))
	}
}

func explainList(v interface{}) []interface{} {
	var out []interface{}
	for _, part := range strings.Split(explainText(v), ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func explainTableNode(r []interface{}, c explainCost) jsonNode {
	n := jsonNode{{"table_name", explainText(r[exTable])}, {"access_type", explainText(r[exType])}}
	if r[exPartitions] != nil {
		n = append(n, jsonField{"partitions", explainList(r[exPartitions])})
	}
	if keys := explainList(r[exPossibleKeys]); len(keys) > 0 {
		n = append(n, jsonField{"possible_keys", keys})
	}
	if r[exKey] != nil {
		n = append(n, jsonField{"key", explainText(r[exKey])})
	}
	if r[exKeyLen] != nil {
		n = append(n, jsonField{"key_length", explainText(r[exKeyLen])})
	}
	if refs := explainList(r[exRef]); len(refs) > 0 {
		n = append(n, jsonField{"ref", refs})
	}
	rows := explainRowCount(r)
	filtered := 100.0
	if f, err := strconv.ParseFloat(explainText(r[exFiltered]), 64); err == nil {
		filtered = f
	}
	produced := int64(float64(rows)*filtered/100 + 0.5)
	if produced < 1 {
		produced = 1
	}
	n = append(n, jsonField{"rows_examined_per_scan", rows}, jsonField{"rows_produced_per_join", produced},
		jsonField{"filtered", strconv.FormatFloat(filtered, 'f', 2, 64)})
	extra := explainText(r[exExtra])
	if strings.Contains(extra, "Using index") && !strings.Contains(extra, "Using index condition") {
		n = append(n, jsonField{"using_index", true})
	}
	if strings.Contains(extra, "Using filesort") {
		n = append(n, jsonField{"using_filesort", true})
	}
	n = append(n, jsonField{"cost_info", jsonNode{{"read_cost", costText(c.read)}, {"eval_cost", costText(c.eval)}, {"prefix_cost", costText(c.prefix)}}})
	return n
}

func explainQueryBlock(block [][]interface{}, subqueries [][][]interface{}) jsonNode {
	q := jsonNode{{"select_id", block[0][exID]}}
	if block[0][exTable] == nil {
		q = append(q, jsonField{"message", explainText(block[0][exExtra])})
	} else {
		costs := explainCosts(block)
		q = append(q, jsonField{"cost_info", jsonNode{{"query_cost", costText(costs[len(costs)-1].prefix)}}})
		if len(block) == 1 {
			q = append(q, jsonField{"table", explainTableNode(block[0], costs[0])})
		} else {
			var loop []interface{}
			for i, r := range block {
				loop = append(loop, jsonNode{{"table", explainTableNode(r, costs[i])}})
			}
			q = append(q, jsonField{"nested_loop", loop})
		}
	}
	if len(subqueries) > 0 {
		var subs []interface{}
		for _, sb := range subqueries {
			subs = append(subs, jsonNode{{"dependent", false}, {"cacheable", true}, {"query_block", explainQueryBlock(sb, nil)}})
		}
		q = append(q, jsonField{"select_list_subqueries", subs})
	}
	return q
}

// explainAsJSON is EXPLAIN FORMAT=JSON: one EXPLAIN column holding the
// plan document.
func explainAsJSON(rows *Rows) *Rows {
	var doc strings.Builder
	if blocks := explainBlocks(rows.rows); len(blocks) > 0 {
		writeExplainJSON(&doc, jsonNode{{"query_block", explainQueryBlock(blocks[0], blocks[1:])}}, 0)
	}
	return &Rows{columns: []string{"EXPLAIN"}, rows: [][]interface{}{{doc.String()}}}
}

// explainAccessLine is a table's access in the tree.
func explainAccessLine(r []interface{}) string {
	table, key := explainText(r[exTable]), explainText(r[exKey])
	extra := explainText(r[exExtra])
	covering := strings.Contains(extra, "Using index") && !strings.Contains(extra, "Using index condition")
	switch explainText(r[exType]) {
	case "const", "eq_ref":
		if covering {
			return "Single-row covering index lookup on " + table + " using " + key
		}
		return "Single-row index lookup on " + table + " using " + key
	case "ref", "ref_or_null":
		if covering {
			return "Covering index lookup on " + table + " using " + key
		}
		return "Index lookup on " + table + " using " + key
	case "range":
		if covering {
			return "Covering index range scan on " + table + " using " + key
		}
		return "Index range scan on " + table + " using " + key
	case "index":
		if covering {
			return "Covering index scan on " + table + " using " + key
		}
		return "Index scan on " + table + " using " + key
	case "fulltext":
		return "Full-text index search on " + table + " using " + key
	}
	if r[exPartitions] != nil {
		return "Table scan on " + table + " (partitions: " + explainText(r[exPartitions]) + ")"
	}
	return "Table scan on " + table
}

// explainActualStats holds measured execution statistics for EXPLAIN ANALYZE.
type explainActualStats struct {
	Rows      int64
	ElapsedMs float64
	Loops     int64
}

func (a *explainActualStats) format() string {
	if a == nil {
		return ""
	}
	return fmt.Sprintf(" (actual time=%.3f..%.3f rows=%d loops=%d)", a.ElapsedMs, a.ElapsedMs, a.Rows, a.Loops)
}

// explainAsTree is EXPLAIN FORMAT=TREE: MySQL's indented iterator lines.
func explainAsTree(rows *Rows, stmt query.Statement) *Rows {
	return explainAsTreeWithActual(rows, stmt, nil)
}

// explainAsTreeWithActual formats EXPLAIN FORMAT=TREE, annotating the root
// iterator with actual execution time and row count when actual != nil.
func explainAsTreeWithActual(rows *Rows, stmt query.Statement, actual *explainActualStats) *Rows {
	var b strings.Builder
	blocks := explainBlocks(rows.rows)
	if len(blocks) == 0 || blocks[0][0][exTable] == nil {
		b.WriteString("-> Rows fetched before execution  (cost=0.00..0.00 rows=1)" + actual.format() + "\n")
		return &Rows{columns: []string{"EXPLAIN"}, rows: [][]interface{}{{b.String()}}}
	}
	block := blocks[0]
	costs := explainCosts(block)
	var where query.Expression
	if s, ok := stmt.(*query.SelectStmt); ok {
		where = s.Where
	}
	cost := func(i int) string {
		return fmt.Sprintf("  (cost=%s rows=%d)", costText(costs[i].prefix), explainRowCount(block[i]))
	}
	rootMarked := false
	line := func(depth int, text string) {
		suffix := ""
		if !rootMarked && actual != nil {
			suffix = actual.format()
			rootMarked = true
		}
		b.WriteString(strings.Repeat("    ", depth) + "-> " + text + suffix + "\n")
	}
	depth := 0
	if len(block) > 1 {
		line(0, "Nested loop inner join"+cost(len(block)-1))
		depth = 1
	}
	for i, r := range block {
		if i == 0 && where != nil && strings.Contains(explainText(r[exExtra]), "Using where") {
			cond := catalog.ExpressionSQL(where)
			if !strings.HasPrefix(cond, "(") {
				cond = "(" + cond + ")"
			}
			line(depth, "Filter: "+cond+cost(i))
			line(depth+1, explainAccessLine(r)+cost(i))
			continue
		}
		line(depth, explainAccessLine(r)+cost(i))
	}
	return &Rows{columns: []string{"EXPLAIN"}, rows: [][]interface{}{{b.String()}}}
}
