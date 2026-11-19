package catalog

// Truthy reports whether v is true as a condition, as MySQL reads it (a
// non-zero number; a string by its leading number). Stored program
// conditions (IF, WHILE, ...) use it.
func Truthy(v interface{}) bool {
	return toBool(v)
}

// FitToDeclaredType converts v as a column of the declared type sqlType
// would store it (INT rounds, VARCHAR(n) checks its length, DATE
// normalizes): stored program variables and parameters of that type hold
// it so. name is the variable's, which errors name as MySQL does ("Out of
// range value for column 'y' at row 1").
func FitToDeclaredType(v interface{}, sqlType, name string) (interface{}, error) {
	t := &TableDef{Name: name, Columns: []ColumnDef{{Name: name, Type: storageClassOf(sqlType), SQLType: sqlType}}}
	row := []interface{}{v}
	if err := enforceColumnTypes(t, row); err != nil {
		return nil, err
	}
	return row[0], nil
}
