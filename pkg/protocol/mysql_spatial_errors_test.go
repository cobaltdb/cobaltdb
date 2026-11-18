package protocol

import (
	"errors"
	"testing"
)

// TestSpatialErrorCodes pins the MySQL codes and SQLSTATEs of the spatial
// functions' errors (they went out as 1105, and the latitude/longitude
// range errors as 1264).
func TestSpatialErrorCodes(t *testing.T) {
	for msg, want := range map[string]struct {
		code  uint16
		state string
	}{
		"Invalid GIS data provided to function st_astext.": {3037, "22023"},
		"Binary geometry function st_contains given two geometries of different srids: 0 and 4326, which should have been identical.":                    {3033, "HY000"},
		"There's no spatial reference system with SRID 9999.":                                                                                            {3548, "SR001"},
		"Latitude 100.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000].":                                    {3617, "22S03"},
		"Longitude 200.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000].":                                 {3616, "22S02"},
		"Function st_latitude is only defined for geographic spatial reference systems, but one of its arguments is in SRID 0, which is not geographic.": {3726, "22S00"},
		"WKT value is a geometry of unexpected type LINESTRING in st_pointfromtext.":                                                                     {3516, "22S01"},
	} {
		code, _ := mysqlErrorText(errors.New(msg), "d")
		if code != want.code || mysqlSQLStates[code] != want.state && want.state != "HY000" {
			t.Errorf("%q -> %d (%s), want %d (%s)", msg, code, mysqlSQLStates[code], want.code, want.state)
		}
	}
}
