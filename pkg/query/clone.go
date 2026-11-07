package query

import "reflect"

// CloneStatement returns a deep copy of stmt.
func CloneStatement(stmt Statement) Statement {
	if stmt == nil {
		return nil
	}
	cloned := (&astCloner{}).clone(reflect.ValueOf(stmt))
	if !cloned.IsValid() || cloned.IsNil() {
		return nil
	}
	return cloned.Interface().(Statement)
}

// CloneExpression returns a deep copy of expr.
func CloneExpression(expr Expression) Expression {
	if expr == nil {
		return nil
	}
	cloned := (&astCloner{}).clone(reflect.ValueOf(expr))
	if !cloned.IsValid() || cloned.IsNil() {
		return nil
	}
	return cloned.Interface().(Expression)
}

// astCloner deep-copies an AST keeping its shared pointers shared: a
// node reached twice (a multi-table DELETE's JOIN table is also in its
// USING list, and the catalog matches them by pointer) is copied once.
// Copying it twice made the copy's JOIN a second, unconditioned table, so
// a cloned DELETE p FROM p JOIN t ON ... WHERE ... deleted every row.
type astCloner struct {
	seen map[uintptr]reflect.Value
}

func (c *astCloner) clone(v reflect.Value) reflect.Value {
	if !v.IsValid() {
		return v
	}

	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		// A statement's user variable store is shared by its copies: the
		// assignments of the copy that runs must reach it.
		if _, ok := v.Interface().(UserVariables); ok {
			return v
		}
		cloned := c.clone(v.Elem())
		out := reflect.New(v.Type()).Elem()
		out.Set(cloned)
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		if prev, ok := c.seen[v.Pointer()]; ok && prev.Type() == v.Type() {
			return prev
		}
		out := reflect.New(v.Type().Elem())
		if c.seen == nil {
			c.seen = make(map[uintptr]reflect.Value)
		}
		c.seen[v.Pointer()] = out
		out.Elem().Set(c.clone(v.Elem()))
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		for i := 0; i < v.NumField(); i++ {
			out.Field(i).Set(c.clone(v.Field(i)))
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			out.Index(i).Set(c.clone(v.Index(i)))
		}
		return out
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		iter := v.MapRange()
		for iter.Next() {
			out.SetMapIndex(c.clone(iter.Key()), c.clone(iter.Value()))
		}
		return out
	default:
		return v
	}
}
