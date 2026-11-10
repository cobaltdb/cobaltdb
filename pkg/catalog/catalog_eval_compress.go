package catalog

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
)

// COMPRESS, UNCOMPRESS and UNCOMPRESSED_LENGTH in MySQL's format: the
// uncompressed length as four little-endian bytes, then a zlib stream,
// with a '.' appended when the result would end in a space (so CHAR
// trailing-space removal cannot damage it); the empty string compresses
// to itself. FreshRSS stores article bodies with COMPRESS() and reads them
// with UNCOMPRESS(): every new article failed with "unknown function".

func init() {
	scalarFunctionHandlers["COMPRESS"] = func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("COMPRESS requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		return mysqlCompress(ValueToStringKey(args[0])), nil
	}
	scalarFunctionHandlers["UNCOMPRESS"] = func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("UNCOMPRESS requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		out, ok := mysqlUncompress(ValueToStringKey(args[0]))
		if !ok {
			return nil, nil // MySQL: NULL with a warning for invalid data
		}
		return out, nil
	}
	scalarFunctionHandlers["UNCOMPRESSED_LENGTH"] = func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("UNCOMPRESSED_LENGTH requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		s := ValueToStringKey(args[0])
		if len(s) < 4 {
			return int64(0), nil
		}
		return int64(binary.LittleEndian.Uint32([]byte(s[:4])) & 0x3FFFFFFF), nil
	}
}

func mysqlCompress(s string) string {
	if s == "" {
		return ""
	}
	var buf bytes.Buffer
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(s))&0x3FFFFFFF)
	buf.Write(n[:])
	w := zlib.NewWriter(&buf)
	_, _ = w.Write([]byte(s))
	_ = w.Close()
	if buf.Bytes()[buf.Len()-1] == ' ' {
		buf.WriteByte('.')
	}
	return buf.String()
}

func mysqlUncompress(s string) (string, bool) {
	if s == "" {
		return "", true
	}
	if len(s) <= 4 {
		return "", false
	}
	want := binary.LittleEndian.Uint32([]byte(s[:4])) & 0x3FFFFFFF
	r, err := zlib.NewReader(bytes.NewReader([]byte(s[4:])))
	if err != nil {
		return "", false
	}
	defer r.Close()
	out, err := io.ReadAll(io.LimitReader(r, int64(want)+1))
	if err != nil || uint32(len(out)) != want {
		return "", false
	}
	return string(out), true
}
