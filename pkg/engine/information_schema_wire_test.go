package engine

import "testing"

// TestInformationSchemaWireCoversColumns: informationSchemaWire (generated
// by mkiswire/gen.py) has an entry for every column of every table in
// informationSchemaColumns, in the same order, so a table whose columns
// change is regenerated with them.
func TestInformationSchemaWireCoversColumns(t *testing.T) {
	for table, cols := range informationSchemaColumns {
		wire := informationSchemaWire[table]
		if len(wire) != len(cols) {
			t.Errorf("%s: %d wire columns, %d columns", table, len(wire), len(cols))
			continue
		}
		for i, c := range cols {
			if wire[i].Name != c.name {
				t.Errorf("%s column %d: wire %s, column %s", table, i, wire[i].Name, c.name)
			}
		}
	}
	if len(informationSchemaWire) != len(informationSchemaColumns) {
		t.Errorf("%d wire tables, %d tables", len(informationSchemaWire), len(informationSchemaColumns))
	}
}
