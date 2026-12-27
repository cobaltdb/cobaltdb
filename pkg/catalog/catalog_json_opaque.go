package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL field types of binary strings embedded in JSON as opaque values
// (query.JSONOpaqueEvaluator).
const (
	opaqueVarBinary  = 15
	opaqueBit        = 16
	opaqueTinyBlob   = 249
	opaqueMediumBlob = 250
	opaqueLongBlob   = 251
	opaqueBlob       = 252
	opaqueBinary     = 254
)

// opaqueBlobRank lists the BLOB types (a choice holding one is a BLOB).
var opaqueBlobRank = map[int]int{opaqueTinyBlob: 1, opaqueBlob: 2, opaqueMediumBlob: 3, opaqueLongBlob: 4}

// JSONOpaqueType is the MySQL field type of e, a binary string embedded
// in JSON (query.JSONOpaqueEvaluator): a column's declared type (BIT
// columns too), the common type of MIN/MAX/ANY_VALUE/IF/COALESCE/CASE
// over such values, LONGBLOB for GROUP_CONCAT and VARBINARY for other
// binary strings.
func (ctx *EvalContext) JSONOpaqueType(e query.Expression) (int, bool) {
	return ctx.jsonOpaqueType(e, 0)
}

func (ctx *EvalContext) jsonOpaqueType(e query.Expression, depth int) (int, bool) {
	if e == nil || depth > 32 {
		return 0, false
	}
	switch x := e.(type) {
	case *query.AliasExpr:
		return ctx.jsonOpaqueType(x.Expr, depth+1)
	case *query.Identifier:
		if col := ctx.columnNamed("", x.Name); col != nil {
			return ctx.columnOpaqueType(col) // GEOMETRY is GeoJSON
		}
	case *query.QualifiedIdentifier:
		if col := ctx.columnNamed(x.Table, x.Column); col != nil {
			return ctx.columnOpaqueType(col)
		}
	case *query.SubqueryExpr:
		// A scalar subquery is a choice of its column's values.
		if x.Query != nil && len(x.Query.Columns) == 1 && ctx.Catalog != nil {
			colls := ctx.Catalog.resultCollations(x.Query)
			if len(colls) == 1 {
				if t, ok := strings.CutPrefix(colls[0], binaryMarker); ok {
					typ, isOpaque := ctx.columnOpaqueType(&ColumnDef{SQLType: t})
					if opaqueBlobRank[typ] > 0 {
						typ = opaqueBlob
					}
					return typ, isOpaque
				}
			}
		}
	case *query.NullLiteral:
		return 0, false
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "MIN", "MAX", "ANY_VALUE":
			if len(x.Args) == 1 {
				return ctx.jsonOpaqueType(x.Args[0], depth+1)
			}
		case "COALESCE", "IFNULL":
			return ctx.commonOpaqueType(x.Args, depth)
		case "IF":
			if len(x.Args) == 3 {
				return ctx.commonOpaqueType(x.Args[1:], depth)
			}
		case "NULLIF":
			if len(x.Args) == 2 {
				return ctx.commonOpaqueType(x.Args[:1], depth)
			}
		case "ST_ASBINARY", "ST_ASWKB":
			return opaqueLongBlob, true
		case "GROUP_CONCAT":
			if ctx.IsBinaryString(e) {
				return opaqueLongBlob, true
			}
			return 0, false
		}
	case *query.CaseExpr:
		branches := make([]query.Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
		return ctx.commonOpaqueType(branches, depth)
	}
	if ctx.IsBinaryString(e) {
		return opaqueVarBinary, true
	}
	return 0, false
}

// commonOpaqueType is the opaque type of a choice among exprs (NULLs
// skipped), as MySQL types IF, COALESCE, CASE and NULLIF: BLOB when one
// is a BLOB type, their type when all have the same, else VARBINARY (a
// character string among them too); ok is false when none is a binary
// string.
func (ctx *EvalContext) commonOpaqueType(exprs []query.Expression, depth int) (int, bool) {
	typ, binary, mixed, blob := 0, false, false, false
	for _, a := range exprs {
		if _, null := a.(*query.NullLiteral); null {
			continue
		}
		t, ok := ctx.jsonOpaqueType(a, depth+1)
		if !ok {
			mixed = true
			continue
		}
		blob = blob || opaqueBlobRank[t] > 0
		switch {
		case !binary:
			typ, binary = t, true
		case typ != t:
			mixed = true
		}
	}
	switch {
	case !binary:
		return 0, false
	case blob:
		return opaqueBlob, true
	case mixed:
		return opaqueVarBinary, true
	}
	return typ, true
}

// columnOpaqueType is the opaque type of a binary or BIT column.
func (ctx *EvalContext) columnOpaqueType(col *ColumnDef) (int, bool) {
	if col == nil || col.SQLType == "" {
		return 0, false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return 0, false
	}
	switch d.dataType {
	case "varbinary":
		return opaqueVarBinary, true
	case "binary":
		return opaqueBinary, true
	case "tinyblob":
		return opaqueTinyBlob, true
	case "blob":
		return opaqueBlob, true
	case "mediumblob":
		return opaqueMediumBlob, true
	case "longblob":
		return opaqueLongBlob, true
	case "bit":
		return opaqueBit, true
	}
	return 0, false
}

// geometryResultFunctions return a geometry (ST_AsBinary/ST_AsWKB, which
// return WKB without an SRID, are not among them).
func geometryResultFunction(name string) bool {
	switch name {
	case "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON",
		"GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		return true
	case "ST_ASBINARY", "ST_ASWKB", "ST_BUFFER_STRATEGY":
		return false
	}
	return strings.HasPrefix(name, "ST_")
}

// JSONGeometry is the GeoJSON of v, the value of e, when e is a geometry
// (a spatial column or a function returning one), as MySQL embeds a
// geometry in JSON (query.JSONGeometryEvaluator).
func (ctx *EvalContext) JSONGeometry(e query.Expression, v interface{}) (string, bool) {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	case *query.FunctionCall:
		if !geometryResultFunction(strings.ToUpper(x.Name)) {
			return "", false
		}
	default:
		return "", false
	}
	if col != nil {
		d, ok := mysqlDeclaredColumnType(col.SQLType)
		if !ok || !spatialDataType(d.dataType) {
			return "", false
		}
	} else if _, isCall := e.(*query.FunctionCall); !isCall {
		return "", false
	}
	g, ok := parseGeometryValue(v)
	if !ok || g == nil {
		return "", false
	}
	return g.geoJSON(-1), true
}

// spatialDataType reports MySQL's spatial data types.
func spatialDataType(dataType string) bool {
	switch dataType {
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring",
		"multipolygon", "geometrycollection", "geomcollection":
		return true
	}
	return false
}
