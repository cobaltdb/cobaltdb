package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// SetServerSQLMode sets the server's sql_mode (@@GLOBAL.sql_mode), the one
// MySQL protocol sessions start with and SET sql_mode = DEFAULT restores:
// MySQL 8.4's default unless set, which refuses zero dates (NO_ZERO_DATE,
// NO_ZERO_IN_DATE) in strict mode. An unknown mode name is an error.
// It applies to sessions created afterwards; call it before serving.
func SetServerSQLMode(mode string) error {
	normalized, err := normalizeSQLMode(mode)
	if err != nil {
		return err
	}
	if strings.EqualFold(normalized, "DEFAULT") {
		normalized = catalog.DefaultSQLMode
	}
	catalog.SetServerSQLMode(normalized)
	return nil
}

// ValidateSQLMode reports whether SetServerSQLMode accepts mode,
// without setting it (configuration validation).
func ValidateSQLMode(mode string) error {
	_, err := normalizeSQLMode(mode)
	return err
}
