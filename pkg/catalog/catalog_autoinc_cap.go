package catalog

// cappedAutoIncrement returns the value an AUTO_INCREMENT primary key
// takes when the table's counter has passed the largest value its declared
// type holds (TINYINT 127, TINYINT UNSIGNED 255, SMALLINT, MEDIUMINT): that
// largest value, as in MySQL, so the insert fails as a duplicate key (1062)
// once a row holds it. The generated value was used as the row's key
// while the column stored it clamped (non-strict) or refused it (1264,
// strict), so a non-strict INSERT stored a second row with the same
// primary key value under another key. Keyless tables' row ids and
// composite keys are not capped.
func cappedAutoIncrement(table *TableDef, v int64) int64 {
	if len(table.PrimaryKey) != 1 {
		return v
	}
	idx := table.GetColumnIndex(table.PrimaryKey[0])
	if idx < 0 || table.Columns[idx].SQLType == "" {
		return v
	}
	if l := declaredLimitsFor(table.Columns[idx].SQLType); l.hasRange && v > l.maxInt {
		return l.maxInt
	}
	return v
}

// storedRowIsLive reports whether stored row bytes hold a live row (not a
// delete tombstone).
func storedRowIsLive(data []byte, ncols int) bool {
	_, live, err := decodeLiveRow(data, ncols)
	return err == nil && live
}
