package catalog

import (
	"encoding/binary"
	"strconv"
)

// rowKeyForDedup is the key DISTINCT, set operations, window partitions
// and row matching compare rows by: equal keys for values that compare
// equal there. Each value is a tag byte and, for a value that is not
// NULL, a uvarint length and its bytes: text (string, StringBox, []byte,
// and other types by ValueToStringKey) as is, numbers (int64, int, whole
// or not float64, bool as 1/0) as their decimal text. Text was written as
// hex, which doubled the key of every text value: DISTINCT c over 1M
// distinct 120-byte values held 190 MB of keys. Text and numbers are
// tagged apart (the hex text of '5' was the key of the number 35).
func rowKeyForDedup(vals []interface{}) string {
	var arr [256]byte
	b := arr[:0]
	var num [32]byte
	for _, val := range vals {
		switch v := val.(type) {
		case nil:
			b = append(b, dedupNull)
		case string:
			b = appendDedupText(b, v)
		case *string:
			if v == nil {
				b = appendDedupText(b, "")
			} else {
				b = appendDedupText(b, *v)
			}
		case StringBox:
			b = appendDedupText(b, v.String())
		case []byte:
			b = append(b, dedupText)
			b = binary.AppendUvarint(b, uint64(len(v)))
			b = append(b, v...)
		case int64:
			b = appendDedupNumber(b, strconv.AppendInt(num[:0], v, 10))
		case int:
			b = appendDedupNumber(b, strconv.AppendInt(num[:0], int64(v), 10))
		case float64:
			b = appendDedupNumber(b, strconv.AppendFloat(num[:0], v, 'f', -1, 64))
		case bool:
			// TRUE is 1 (MySQL has no boolean type).
			if v {
				b = appendDedupNumber(b, []byte{'1'})
			} else {
				b = appendDedupNumber(b, []byte{'0'})
			}
		default:
			b = appendDedupText(b, ValueToStringKey(v))
		}
	}
	return string(b)
}

const (
	dedupNull   = 0x01
	dedupText   = 0x02
	dedupNumber = 0x03
)

func appendDedupText(b []byte, s string) []byte {
	b = append(b, dedupText)
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendDedupNumber(b, text []byte) []byte {
	b = append(b, dedupNumber)
	b = binary.AppendUvarint(b, uint64(len(text)))
	return append(b, text...)
}
