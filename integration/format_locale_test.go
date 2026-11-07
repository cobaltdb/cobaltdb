package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// FORMAT ignored its locale argument (always en_US), and LCASE/UCASE did
// not exist. Expected values are MySQL 8.4's.
func TestFormatLocaleAndCaseAliases(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT FORMAT(1234567.891, 2, 'de_DE')":  "1.234.567,89",
		"SELECT FORMAT(-1234.5, 0, 'DE_de')":      "-1.235",
		"SELECT FORMAT(1234567.891, 2, 'fr_FR')":  "1234567,89",
		"SELECT FORMAT(1234567.891, 2, 'ru_RU')":  "1 234 567,89",
		"SELECT FORMAT(1234567890.5, 1, 'en_IN')": "1,23,45,67,890.5",
		"SELECT FORMAT(1234567.891, 2, 'de_CH')":  "1'234'567.89",
		"SELECT FORMAT(1234567.891, 2, 'tr_TR')":  "1.234.567,89",
		"SELECT FORMAT(1234567.891, 2, 'xx_YY')":  "1,234,567.89",
		"SELECT FORMAT(-0.4, 0, 'de_DE')":         "0",
		"SELECT FORMAT(1234.5, 1, NULL)":          "1,234.5",
		"SELECT LCASE('AbC')":                     "abc",
		"SELECT UCASE('aBc')":                     "ABC",
	} {
		var got interface{}
		if err := db.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if fmt.Sprint(got) != want {
			t.Errorf("%s = %v, want %s", q, got, want)
		}
	}
}
