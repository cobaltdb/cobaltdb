package catalog

import (
	"fmt"
	"testing"
)

// decodeVersionedRowColumns skips the columns need leaves out whatever
// they hold - documents with brackets and quotes inside strings, escaped
// strings, exponents, exact decimals, literals - without falling back to
// the slow decoder, and decodes the others as the full decoder does.
func TestDecodeVersionedRowColumnsSkipsUnneeded(t *testing.T) {
	rows := []string{
		`{"data":[1,{"a":[1,"]}",{"b":"x\"}"}]},"q\"u,o]te",2.5e+21,"abc",null,true,123456789012345678.25,[1,[2]],-7],"version":{"created_at":5,"deleted_at":0}}`,
		`{"data":[ 2 , [ ] , "" , 1.5 , "\\" , false , 0 , {} , 3 ],"version":{"created_at":1,"deleted_at":9}}`,
		`{"data":[3,null],"version":{"created_at":1,"deleted_at":0}}`,
	}
	const numCols = 10
	for _, data := range rows {
		full, err := decodeVersionedRow([]byte(data), numCols)
		if err != nil {
			t.Fatal(err)
		}
		for mask := 0; mask < 1<<numCols; mask += 37 {
			need := make([]bool, numCols)
			for i := range need {
				need[i] = mask&(1<<i) != 0
			}
			got, _, ok := decodeVersionedRowColumns([]byte(data), numCols, make([]interface{}, numCols), make([]string, numCols), 0, need)
			if !ok {
				t.Fatalf("%s mask %b: fell back", data, mask)
			}
			if got.Version != full.Version {
				t.Fatalf("%s mask %b: version %v, want %v", data, mask, got.Version, full.Version)
			}
			for i := 0; i < numCols; i++ {
				want := full.Data[i]
				if !need[i] {
					want = nil
				}
				if fmt.Sprint(got.Data[i]) != fmt.Sprint(want) {
					t.Fatalf("%s mask %b: column %d = %v, want %v", data, mask, i, got.Data[i], want)
				}
			}
		}
	}
}
