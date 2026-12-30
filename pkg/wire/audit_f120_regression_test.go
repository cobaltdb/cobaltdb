package wire

import (
	"fmt"
	"reflect"
	"testing"
)

func TestRegressionF120(t *testing.T) {
	check := func(i int) (bool, string) {
		values := []interface{}{[]float64{1}, []int{1}, []float32{1}, []bool{true}, []int64(nil)}
		original := values[i]
		rv := reflect.ValueOf(original)
		want := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		reflect.Copy(want, rv)
		if rv.IsNil() {
			want = reflect.Zero(rv.Type())
		}
		var copied interface{}
		if i == 3 {
			copied = NewResultMessage([]string{"c"}, [][]interface{}{{original}}).Rows[0][0]
		} else {
			copied = NewQueryMessage("q", original).Params[0]
		}
		start, done := make(chan struct{}), make(chan struct{})
		go func() {
			<-start
			if rv.Len() > 0 {
				rv.Index(0).Set(reflect.Zero(rv.Type().Elem()))
			}
			close(done)
		}()
		close(start)
		<-done
		return reflect.DeepEqual(copied, want.Interface()), fmt.Sprintf("want %#v got %#v", want.Interface(), copied)
	}
	for i := 0; i < 5; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
