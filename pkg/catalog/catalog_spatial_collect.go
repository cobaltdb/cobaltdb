package catalog

import "fmt"

// aggregateFailure is an aggregate's error returned through the reduce
// functions, which return values only; the callers that can fail the
// statement turn it back into the error (aggregateFailureErr).
type aggregateFailure struct{ err error }

// aggregateFailureErr is v's error when v is an aggregateFailure.
func aggregateFailureErr(v interface{}) error {
	if f, ok := v.(aggregateFailure); ok {
		return f.err
	}
	return nil
}

// stCollect is the ST_Collect aggregate: the non-NULL geometries in row
// order, as a MULTIPOINT, MULTILINESTRING or MULTIPOLYGON when all are
// points, lines or polygons, else a GEOMETRYCOLLECTION of them (MULTI*
// members kept whole); NULL without any. A non-geometry is 3037 and
// geometries of two SRIDs 4034, as in MySQL.
func stCollect(values []interface{}) interface{} {
	const fn = "ST_COLLECT"
	var parts []*geometry
	for _, v := range values {
		g, err := geomArg(fn, v)
		if err != nil {
			return aggregateFailure{err}
		}
		if g == nil {
			continue
		}
		if len(parts) > 0 && parts[0].srid != g.srid {
			return aggregateFailure{fmt.Errorf("Arguments to function st_collect contains geometries with different SRIDs: %d and %d. All geometries must have the same SRID.", parts[0].srid, g.srid)} //nolint:staticcheck // MySQL's message (4034)
		}
		parts = append(parts, g)
	}
	if len(parts) == 0 {
		return nil
	}
	kind := uint32(geomGeometryCollection)
	if k := parts[0].kind; k >= geomPoint && k <= geomPolygon {
		kind = k + 3
		for _, p := range parts[1:] {
			if p.kind != k {
				kind = geomGeometryCollection
				break
			}
		}
	}
	return (&geometry{kind: kind, srid: parts[0].srid, parts: parts}).encode()
}
