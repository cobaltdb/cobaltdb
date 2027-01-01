package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// RenameView renames a view, as MySQL's RENAME TABLE renames views: its
// definition, stored text (the name after VIEW rewritten), creation time,
// creation character sets and INSTEAD OF triggers move to the new name.
// It is recorded like a DROP VIEW + CREATE VIEW, so ROLLBACK restores it.
func (c *Catalog) RenameView(oldName, newName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	if err := validateTableName(newName); err != nil {
		return err
	}
	q, ok := c.views[oldName]
	if !ok {
		return ErrTableNotFound
	}
	if _, exists := c.views[newName]; exists {
		return ErrTableExists
	}
	if _, exists := c.tables[newName]; exists {
		return ErrTableExists
	}
	oldSQL := c.viewSQL[oldName]
	temporary := c.viewTemporary[oldName]
	sql := renameViewSQL(oldSQL, newName)
	if sql == "" {
		sql = createViewSQL(newName, q)
	}
	if !temporary {
		if err := c.deleteCatalogDef("view:" + oldName); err != nil {
			return fmt.Errorf("failed to delete view metadata %s: %w", oldName, err)
		}
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{action: undoDropView, viewName: oldName, viewQuery: cloneSelectStmt(q),
			viewSQL: oldSQL, viewTemporary: temporary})
		c.appendUndoEntry(undoEntry{action: undoCreateView, viewName: newName, viewSQL: sql, viewTemporary: temporary})
	}
	c.views[newName] = q
	c.viewSQL[newName] = sql
	c.viewTemporary[newName] = temporary
	delete(c.views, oldName)
	delete(c.viewSQL, oldName)
	delete(c.viewTemporary, oldName)
	// The old name's time stays for a ROLLBACK to find; a view created
	// under it later takes its own (noteViewCreated).
	if t, ok := c.viewCreated[oldName]; ok {
		c.viewCreated[newName] = t
	}
	if cs, ok := c.creationCharsets["view:"+oldName]; ok {
		c.noteCreationCharset("view:"+newName, cs[0], cs[1])
	}
	if !temporary {
		if err := c.storeViewDef(newName, sql); err != nil {
			return fmt.Errorf("failed to store view metadata %s: %w", newName, err)
		}
	}
	return c.renameTriggerTableLocked(oldName, newName)
}

// renameViewSQL replaces the view name after VIEW in CREATE VIEW text
// (a qualified name whole), keeping the rest as written; "" when not
// found.
func renameViewSQL(sql, newName string) string {
	tokens, err := query.Tokenize(sql)
	if err != nil {
		return ""
	}
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].Type != query.TokenView {
			continue
		}
		first, last := tokens[i+1], tokens[i+1]
		if i+3 < len(tokens) && tokens[i+2].Type == query.TokenDot {
			last = tokens[i+3]
		}
		if first.End <= first.Pos || last.End > len(sql) {
			return ""
		}
		return sql[:first.Pos] + "`" + strings.ReplaceAll(newName, "`", "``") + "`" + sql[last.End:]
	}
	return ""
}
