package catalog

import "fmt"

// UnknownStarTableError is MySQL's 1051 for a qualified star naming no
// table of its SELECT's FROM clause: "Unknown table 'y'", the qualifier
// as written and no schema (MySQL 8.4 and 8.0), unlike DROP TABLE's 1051,
// which names the schema (#74).
type UnknownStarTableError struct {
	Table string
}

func (e *UnknownStarTableError) Error() string {
	return fmt.Sprintf("Unknown table '%s'", e.Table)
}
