package catalog

import "testing"

func TestRowLiveFast(t *testing.T) {
	live, err := encodeVersionedRow([]interface{}{int64(1), `x"deleted_at":5}}`}, nil)
	if err != nil {
		t.Fatal(err)
	}
	deleted, err := encodeVersionedRowFull([]interface{}{int64(2), "y"}, RowVersion{CreatedAt: 1, DeletedAt: 7})
	if err != nil {
		t.Fatal(err)
	}
	binary, err := encodeVersionedRowFull([]interface{}{int64(3), []byte{0, 1, 2}}, RowVersion{CreatedAt: 1})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		row      []byte
		live, ok bool
	}{
		{"live row whose text holds the key", live, true, true},
		{"deleted row", deleted, false, true},
		{"nested JSON with the key", []byte(`{"data":[{"deleted_at":9}],"version":{"created_at":1,"deleted_at":0}}`), true, true},
		{"binary row", binary, false, false},
		{"no version", []byte(`{"data":[1]}`), false, false},
		{"trailing field", []byte(`{"data":[1],"version":{"created_at":1,"deleted_at":0},"bin":[0]}`), false, false},
		{"empty", nil, false, false},
	}
	for _, tc := range cases {
		live, ok := rowLiveFast(tc.row)
		if live != tc.live || ok != tc.ok {
			t.Errorf("%s: rowLiveFast(%q) = %v, %v; want %v, %v", tc.name, tc.row, live, ok, tc.live, tc.ok)
		}
		if !tc.ok {
			continue
		}
		_, decodedLive, err := decodeLiveRow(tc.row, 2)
		if err != nil || decodedLive != tc.live {
			t.Errorf("%s: decodeLiveRow disagrees: live=%v err=%v", tc.name, decodedLive, err)
		}
	}
}
