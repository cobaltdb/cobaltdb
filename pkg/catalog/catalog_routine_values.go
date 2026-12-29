package catalog

import "fmt"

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
	// The ENUM check a column implies is a CHECK constraint, which a
	// routine's value has not: an unknown member is 1265 here.
	if values := enumValues(sqlType); values != nil {
		if s, ok := toString(row[0]); ok && !enumMember(values, s) && s != "" {
			return nil, fmt.Errorf("Data truncated for column '%s' at row 1", name) //nolint:staticcheck // MySQL's message (1265)
		}
	}
	return row[0], nil
}
