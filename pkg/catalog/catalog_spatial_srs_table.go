package catalog

import (
	"bufio"
	"bytes"
	"compress/gzip"
	_ "embed" // st_spatial_reference_systems.tsv.gz
	"strconv"
	"strings"
	"sync"
)

// information_schema.ST_SPATIAL_REFERENCE_SYSTEMS: MySQL 8.4's 5238
// spatial reference systems (name, id, organization, its id, WKT
// definition, description), in the order MySQL lists them. Generated from
// a MySQL 8.4 server (SELECT * FROM the table, tab-separated, NULL as the
// word NULL), gzip-compressed. Geometry checks still know only the
// systems in spatialReferenceSystems.
//
//go:embed st_spatial_reference_systems.tsv.gz
var stSpatialReferenceSystemsGz []byte

var stSpatialReferenceSystemsColumns = []string{"SRS_NAME", "SRS_ID", "ORGANIZATION", "ORGANIZATION_COORDSYS_ID", "DEFINITION", "DESCRIPTION"}

var (
	stSRSOnce sync.Once
	stSRSRows [][]interface{}
)

// stSpatialReferenceSystemRows decodes the table once; rows are shared,
// so callers copy before changing one.
func stSpatialReferenceSystemRows() [][]interface{} {
	stSRSOnce.Do(func() {
		zr, err := gzip.NewReader(bytes.NewReader(stSpatialReferenceSystemsGz))
		if err != nil {
			return
		}
		defer zr.Close()
		sc := bufio.NewScanner(zr)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		for sc.Scan() {
			f := strings.Split(sc.Text(), "\t")
			if len(f) != 6 {
				continue
			}
			row := make([]interface{}, 6)
			for i, v := range f {
				switch {
				case v == "NULL":
					row[i] = nil
				case i == 1 || i == 3:
					n, _ := strconv.ParseInt(v, 10, 64)
					row[i] = n
				default:
					row[i] = v
				}
			}
			stSRSRows = append(stSRSRows, row)
		}
	})
	return stSRSRows
}
