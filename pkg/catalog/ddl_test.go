package catalog

import (
	"testing"
)

func TestValidateTableName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"valid_simple", "users", false},
		{"valid_with_underscore", "user_profiles", false},
		{"valid_with_numbers", "table1", false},
		{"valid_starts_underscore", "_temp", false},
		{"empty_name", "", true},
		{"starts_with_number", "1table", false}, // MySQL allows it (`2fa_tokens`)
		{"contains_space", "user name", true},
		{"contains_dash", "user-name", true},
		// Reserved words reach the catalog only quoted (the parser refuses
		// them bare), so they are valid names here.
		{"reserved_select", "SELECT", false},
		{"reserved_table", "TABLE", false},
		{"reserved_insert", "INSERT", false},
		{"reserved_from", "FROM", false},
		{"reserved_where", "WHERE", false},
		{"reserved_join", "JOIN", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTableName(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateTableName() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateColumnName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"valid_simple", "id", false},
		{"valid_with_underscore", "user_id", false},
		{"valid_with_numbers", "col1", false},
		{"valid_starts_underscore", "_temp", false},
		{"empty_name", "", true},
		{"starts_with_number", "1col", false}, // MySQL allows it
		{"contains_space", "col name", true},
		{"contains_dash", "col-name", true},
		// Reserved words reach the catalog only quoted (the parser refuses
		// them bare), so they are valid names here.
		{"reserved_select", "SELECT", false},
		{"reserved_from", "FROM", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateColumnName(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateColumnName() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
