package protocol

import (
	"strings"
)

// maxPrepCacheEntries bounds a connection's prepare cache.
const maxPrepCacheEntries = 256

// prepCacheEntry is what COM_STMT_PREPARE worked out for a statement text:
// the result column definitions (from running the statement with LIMIT 0,
// DB.PrepareColumns). go-sql-driver and other drivers prepare, execute and
// close the same text for every query, and preparing it again (a parse
// and the LIMIT 0 run) was a quarter of the server's time on point
// queries. An entry is valid for the schema version (every DDL changes it)
// and database it was made with; SET and USE statements clear the cache,
// since session settings can change how a statement reads.
type prepCacheEntry struct {
	schema     uint64
	database   string
	columnDefs []mysqlColumnDefinition
	numColumns int
}

// prepCacheLookup returns the valid entry for sql, or nil.
func (c *MySQLClient) prepCacheLookup(sql string) *prepCacheEntry {
	e := c.prepCache[sql]
	if e == nil {
		return nil
	}
	if e.schema != c.engineDB().SchemaVersion() || e.database != c.database {
		delete(c.prepCache, sql)
		return nil
	}
	return e
}

// prepCacheStore keeps the column definitions prepared for sql under the
// schema version read before they were worked out. Statements reading
// variables (@v, @@v: their types can change between executions) are not
// kept.
func (c *MySQLClient) prepCacheStore(sql string, schema uint64, defs []mysqlColumnDefinition, numColumns int) {
	if strings.IndexByte(sql, '@') >= 0 {
		return
	}
	if c.prepCache == nil || len(c.prepCache) >= maxPrepCacheEntries {
		c.prepCache = make(map[string]*prepCacheEntry)
	}
	c.prepCache[sql] = &prepCacheEntry{schema: schema, database: c.database, columnDefs: defs, numColumns: numColumns}
}

// notePrepCacheQuery clears the cache before a text statement that may
// change session settings (SET, USE) runs.
func (c *MySQLClient) notePrepCacheQuery(sql string) {
	if c.prepCache == nil {
		return
	}
	t := strings.TrimLeft(sql, " \t\r\n(")
	if len(t) >= 3 && (strings.EqualFold(t[:3], "SET") || strings.EqualFold(t[:3], "USE")) {
		c.prepCache = nil
	}
}
