package catalog

import (
	"crypto/aes"
	"crypto/rand"
	"fmt"
	"math"
	"net"
	"strings"
	"sync/atomic"
	"time"
)

// More MySQL builtins found missing by probing every function name MySQL's
// help tables list: AES_ENCRYPT/AES_DECRYPT (block_encryption_mode
// aes-128-ecb, MySQL's default), RANDOM_BYTES, INET6_ATON/INET6_NTOA and
// the IS_IPV4/IS_IPV6 family, TO_SECONDS, UUID_SHORT, FORMAT_BYTES,
// FORMAT_PICO_TIME, LOCALTIME()/LOCALTIMESTAMP(), NAME_CONST, BENCHMARK,
// CURRENT_ROLE, JSON_STORAGE_FREE, LOAD_FILE (NULL: no server files are
// readable, as with secure_file_priv), PS_CURRENT_THREAD_ID/PS_THREAD_ID
// and ICU_VERSION.

var uuidShortCounter = func() *atomic.Uint64 {
	var c atomic.Uint64
	// MySQL: (server_id & 255) << 56 + (startup seconds << 24), then +1 per call.
	c.Store(uint64(time.Now().Unix()) << 24 & (1<<56 - 1))
	return &c
}()

func init() {
	for name, h := range mysqlExtraHandlers {
		scalarFunctionHandlers[name] = h
	}
	scalarFunctionHandlers["LOCALTIME"] = scalarFunctionHandlers["NOW"]
	scalarFunctionHandlers["LOCALTIMESTAMP"] = scalarFunctionHandlers["NOW"]
}

var mysqlExtraHandlers = map[string]func([]interface{}) (interface{}, error){
	"AES_ENCRYPT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || len(args) > 3 {
			return nil, fmt.Errorf("AES_ENCRYPT requires 2 or 3 arguments")
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		block, _ := aes.NewCipher(mysqlAESKey(ValueToStringKey(args[1])))
		data := []byte(ValueToStringKey(args[0]))
		pad := aes.BlockSize - len(data)%aes.BlockSize
		for i := 0; i < pad; i++ {
			data = append(data, byte(pad))
		}
		out := make([]byte, len(data))
		for i := 0; i < len(data); i += aes.BlockSize {
			block.Encrypt(out[i:i+aes.BlockSize], data[i:i+aes.BlockSize])
		}
		return string(out), nil
	},
	"AES_DECRYPT": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || len(args) > 3 {
			return nil, fmt.Errorf("AES_DECRYPT requires 2 or 3 arguments")
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		data := []byte(ValueToStringKey(args[0]))
		if len(data) == 0 || len(data)%aes.BlockSize != 0 {
			return nil, nil
		}
		block, _ := aes.NewCipher(mysqlAESKey(ValueToStringKey(args[1])))
		out := make([]byte, len(data))
		for i := 0; i < len(data); i += aes.BlockSize {
			block.Decrypt(out[i:i+aes.BlockSize], data[i:i+aes.BlockSize])
		}
		pad := int(out[len(out)-1])
		if pad == 0 || pad > aes.BlockSize {
			return nil, nil
		}
		for _, b := range out[len(out)-pad:] {
			if int(b) != pad {
				return nil, nil
			}
		}
		return string(out[:len(out)-pad]), nil
	},
	"RANDOM_BYTES": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("RANDOM_BYTES requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		n, ok := toInt(args[0])
		if !ok || n < 1 || n > 1024 {
			return nil, fmt.Errorf("length value is out of range in 'random_bytes'")
		}
		b := make([]byte, n)
		if _, err := rand.Read(b); err != nil {
			return nil, err
		}
		return string(b), nil
	},
	"INET6_ATON": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		s := ValueToStringKey(args[0]) // spaces make no address: INET6_ATON(' 1.2.3.4') is NULL
		ip := net.ParseIP(s)
		if ip == nil {
			return nil, nil
		}
		if !strings.Contains(s, ":") {
			return string(ip.To4()), nil
		}
		return string(ip.To16()), nil
	},
	"INET6_NTOA": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		b := []byte(ValueToStringKey(args[0]))
		switch len(b) {
		case 4:
			return net.IP(b).String(), nil
		case 16:
			return mysqlIPv6Text(b), nil
		}
		return nil, nil
	},
	"IS_IPV4": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return int64(0), nil
		}
		s := ValueToStringKey(args[0])
		return boolInt(!strings.Contains(s, ":") && net.ParseIP(s) != nil), nil
	},
	"IS_IPV6": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return int64(0), nil
		}
		s := ValueToStringKey(args[0])
		return boolInt(strings.Contains(s, ":") && net.ParseIP(s) != nil), nil
	},
	"IS_IPV4_COMPAT": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return int64(0), nil
		}
		b := []byte(ValueToStringKey(args[0]))
		// IN6_IS_ADDR_V4COMPAT: ::a.b.c.d with a.b.c.d above 0.0.0.1 (:: and
		// ::1 are not).
		return boolInt(len(b) == 16 && allZero(b[:12]) && (b[12]|b[13]|b[14]) != 0 || len(b) == 16 && allZero(b[:15]) && b[15] > 1), nil
	},
	"IS_IPV4_MAPPED": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return int64(0), nil
		}
		b := []byte(ValueToStringKey(args[0]))
		return boolInt(len(b) == 16 && allZero(b[:10]) && b[10] == 0xff && b[11] == 0xff), nil
	},
	"TO_SECONDS": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		days, err := scalarFunctionHandlers["TO_DAYS"](args)
		if err != nil || days == nil {
			return nil, err
		}
		d, ok := toInt(days)
		if !ok {
			return nil, nil
		}
		t, ok := parseFlexibleTimeValue(args[0])
		if !ok {
			return nil, nil
		}
		return int64(d)*86400 + int64(t.Hour()*3600+t.Minute()*60+t.Second()), nil
	},
	// VALIDATE_PASSWORD_STRENGTH is 0 without the validate_password
	// component, as in a MySQL server that has not installed it.
	"VALIDATE_PASSWORD_STRENGTH": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return int64(0), nil
	},
	"UUID_SHORT": func(args []interface{}) (interface{}, error) {
		return int64(uuidShortCounter.Add(1)), nil
	},
	"FORMAT_BYTES": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		f, ok := toFloat64(arithmeticOperand(args[0]))
		if !ok {
			return nil, nil
		}
		units := []string{"bytes", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
		if math.Abs(f) < 1024 {
			return fmt.Sprintf("%4d %s", int64(f), units[0]), nil
		}
		i := 0
		for math.Abs(f) >= 1024 && i < len(units)-1 {
			f /= 1024
			i++
		}
		return formatScaledUnit(f, units[i]), nil
	},
	"FORMAT_PICO_TIME": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		f, ok := toFloat64(arithmeticOperand(args[0]))
		if !ok {
			return nil, nil
		}
		if math.Abs(f) < 1000 {
			return fmt.Sprintf("%3d ps", int64(f)), nil
		}
		steps := []struct {
			div  float64
			unit string
		}{{1000, "ns"}, {1000, "us"}, {1000, "ms"}, {1000, "s"}, {60, "min"}, {60, "h"}, {24, "d"}}
		unit := ""
		for i, s := range steps {
			if i > 0 && math.Abs(f) < s.div {
				break
			}
			f /= s.div
			unit = s.unit
		}
		return formatScaledUnit(f, unit), nil
	},
	"NAME_CONST": func(args []interface{}) (interface{}, error) {
		if len(args) != 2 {
			return nil, fmt.Errorf("NAME_CONST requires 2 arguments")
		}
		return args[1], nil
	},
	"BENCHMARK": func(args []interface{}) (interface{}, error) {
		// NULL for a NULL or negative count, as in MySQL.
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		if n, ok := toFloat64(args[0]); !ok || n < 0 {
			return nil, nil
		}
		return int64(0), nil
	},
	"CURRENT_ROLE": func(args []interface{}) (interface{}, error) {
		return "NONE", nil
	},
	"JSON_STORAGE_FREE": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return int64(0), nil
	},
	"LOAD_FILE": func(args []interface{}) (interface{}, error) {
		return nil, nil
	},
	"PS_CURRENT_THREAD_ID": func(args []interface{}) (interface{}, error) {
		return scalarFunctionHandlers["CONNECTION_ID"](nil)
	},
	"PS_THREAD_ID": func(args []interface{}) (interface{}, error) {
		if len(args) != 1 {
			return nil, fmt.Errorf("PS_THREAD_ID requires 1 argument")
		}
		return args[0], nil
	},
	// INTERVAL(N, N1, N2, ...): the number of N1, N2, ... that are <= N
	// (they are sorted ascending), -1 for a NULL N.
	"INTERVAL": func(args []interface{}) (interface{}, error) {
		if len(args) < 2 {
			return nil, fmt.Errorf("INTERVAL requires at least 2 arguments")
		}
		if args[0] == nil {
			return int64(-1), nil
		}
		n, ok := toFloat64(arithmeticOperand(args[0]))
		if !ok {
			return int64(-1), nil
		}
		i := 0
		for _, a := range args[1:] {
			if a == nil {
				i++
				continue
			}
			v, ok := toFloat64(arithmeticOperand(a))
			if !ok || n < v {
				break
			}
			i++
		}
		return int64(i), nil
	},
	"ICU_VERSION": func(args []interface{}) (interface{}, error) {
		return "77.1", nil
	},
}

// mysqlAESKey folds key into AES-128's 16 bytes as MySQL does (each byte
// XORed into position i mod 16).
func mysqlAESKey(key string) []byte {
	k := make([]byte, 16)
	for i := 0; i < len(key); i++ {
		k[i%16] ^= key[i]
	}
	return k
}

// mysqlIPv6Text writes a 16-byte address as MySQL's INET6_NTOA does:
// IPv4-mapped and IPv4-compatible addresses end in dotted form.
func mysqlIPv6Text(b []byte) string {
	if allZero(b[:10]) && b[10] == 0xff && b[11] == 0xff {
		return "::ffff:" + net.IP(b[12:16]).String()
	}
	if allZero(b[:12]) && (b[12] != 0 || b[13] != 0) {
		return "::" + net.IP(b[12:16]).String()
	}
	return net.IP(b).String()
}

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// formatScaledUnit writes FORMAT_BYTES/FORMAT_PICO_TIME's scaled value as
// MySQL does: two decimals, in exponent form from 100000 units up.
func formatScaledUnit(f float64, unit string) string {
	if math.Abs(f) >= 100000 {
		return fmt.Sprintf("%4.2e %s", f, unit)
	}
	return fmt.Sprintf("%4.2f %s", f, unit)
}
