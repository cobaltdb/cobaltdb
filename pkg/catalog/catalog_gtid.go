package catalog

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// GTID_SUBSET and GTID_SUBTRACT over MySQL's GTID set text, parsed as
// Gtid_set::add_gtid_text does: elements separated by commas (empty ones
// skipped), each a dashed UUID followed by ':'-separated intervals `n` or
// `n-m` (1 <= n <= 2^63-2, an optional '+'; m < n, also a missing m, is
// empty) and tags ([a-z_][a-z0-9_]*,
// up to 32 characters, folded to lower case) that apply to the intervals
// after them; whitespace around every token is skipped. Results are
// written as MySQL writes a set: UUIDs in order, each one's untagged
// intervals first and then each tag's, UUIDs separated by ",\n".
// WAIT_FOR_EXECUTED_GTID_SET and SOURCE_POS_WAIT answer as a server with
// GTID_MODE = OFF that is no replica does.

const maxGTIDNumber = int64(1<<63 - 2)

type gtidInterval struct{ lo, hi int64 }

// gtidSet maps "uuid\x00tag" to its sorted, merged intervals.
type gtidSet map[string][]gtidInterval

func errMalformedGTIDSet(text string) error {
	return fmt.Errorf("Malformed GTID set specification '%s'.", text) //nolint:staticcheck // MySQL's message (1772)
}

func parseGTIDSet(text string) (gtidSet, error) {
	set := gtidSet{}
	bad := errMalformedGTIDSet(text)
	for _, elem := range strings.Split(text, ",") {
		parts := strings.Split(elem, ":")
		uuid := strings.TrimSpace(parts[0])
		if uuid == "" {
			if len(parts) > 1 {
				return nil, bad
			}
			continue
		}
		if !dashedUUID(uuid) {
			return nil, bad
		}
		uuid = strings.ToLower(uuid)
		tag := ""
		for _, p := range parts[1:] {
			p = strings.TrimSpace(p)
			if p == "" {
				return nil, bad
			}
			if c := p[0]; c == '_' || (c|0x20 >= 'a' && c|0x20 <= 'z') {
				if len(p) > 32 || !gtidTag(p) {
					return nil, bad
				}
				tag = strings.ToLower(p)
				continue
			}
			lo, hi, ranged := p, "", false
			if i := strings.IndexByte(p, '-'); i >= 0 {
				lo, hi, ranged = strings.TrimSpace(p[:i]), strings.TrimSpace(p[i+1:]), true
			}
			a, ok := gtidNumber(lo)
			if !ok || a < 1 {
				return nil, bad
			}
			b := a
			if ranged {
				// The end may be missing or 0 (an empty interval), as
				// MySQL's parse_gno reads it.
				if b, ok = gtidNumber(hi); hi != "" && !ok {
					return nil, bad
				}
			}
			if a <= b {
				set.add(uuid+"\x00"+tag, gtidInterval{a, b})
			}
		}
	}
	return set, nil
}

// gtidNumber reads a transaction number: digits after an optional '+',
// up to maxGTIDNumber.
func gtidNumber(s string) (int64, bool) {
	digits := strings.TrimPrefix(s, "+")
	if digits == "" {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n > maxGTIDNumber {
		return 0, false
	}
	return n, true
}

func dashedUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c|0x20 >= 'a' && c|0x20 <= 'f') {
				return false
			}
		}
	}
	return true
}

func gtidTag(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i] | 0x20
		if !(c >= 'a' && c <= 'z' || s[i] == '_' || i > 0 && s[i] >= '0' && s[i] <= '9') {
			return false
		}
	}
	return true
}

// add merges iv into key's intervals.
func (s gtidSet) add(key string, iv gtidInterval) {
	ivs := append(s[key], iv)
	sort.Slice(ivs, func(i, j int) bool { return ivs[i].lo < ivs[j].lo })
	out := ivs[:1]
	for _, v := range ivs[1:] {
		last := &out[len(out)-1]
		if v.lo <= last.hi+1 {
			if v.hi > last.hi {
				last.hi = v.hi
			}
			continue
		}
		out = append(out, v)
	}
	s[key] = out
}

// subtract is s less t.
func (s gtidSet) subtract(t gtidSet) gtidSet {
	out := gtidSet{}
	for key, ivs := range s {
		for _, iv := range ivs {
			rest := []gtidInterval{iv}
			for _, cut := range t[key] {
				var next []gtidInterval
				for _, r := range rest {
					if cut.hi < r.lo || cut.lo > r.hi {
						next = append(next, r)
						continue
					}
					if r.lo < cut.lo {
						next = append(next, gtidInterval{r.lo, cut.lo - 1})
					}
					if r.hi > cut.hi {
						next = append(next, gtidInterval{cut.hi + 1, r.hi})
					}
				}
				rest = next
			}
			for _, r := range rest {
				out.add(key, r)
			}
		}
	}
	return out
}

func (s gtidSet) String() string {
	keys := make([]string, 0, len(s))
	for k, ivs := range s {
		if len(ivs) > 0 {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys) // "uuid\x00" sorts before "uuid\x00tag"
	var b strings.Builder
	prev := ""
	for _, k := range keys {
		uuid, tag, _ := strings.Cut(k, "\x00")
		if uuid != prev {
			if prev != "" {
				b.WriteString(",\n")
			}
			b.WriteString(uuid)
			prev = uuid
		}
		if tag != "" {
			b.WriteString(":" + tag)
		}
		for _, iv := range s[k] {
			b.WriteString(":" + strconv.FormatInt(iv.lo, 10))
			if iv.hi != iv.lo {
				b.WriteString("-" + strconv.FormatInt(iv.hi, 10))
			}
		}
	}
	return b.String()
}

func gtidSetArgs(args []interface{}) (a, b gtidSet, null bool, err error) {
	for _, v := range args {
		if v == nil {
			return nil, nil, true, nil
		}
	}
	if a, err = parseGTIDSet(ValueToStringKey(args[0])); err != nil {
		return nil, nil, false, err
	}
	b, err = parseGTIDSet(ValueToStringKey(args[1]))
	return a, b, false, err
}

func gtidSubsetHandler(args []interface{}) (interface{}, error) {
	a, b, null, err := gtidSetArgs(args)
	if null || err != nil {
		return nil, err
	}
	if len(a.subtract(b).String()) == 0 {
		return int64(1), nil
	}
	return int64(0), nil
}

func gtidSubtractHandler(args []interface{}) (interface{}, error) {
	a, b, null, err := gtidSetArgs(args)
	if null || err != nil {
		return nil, err
	}
	return a.subtract(b).String(), nil
}

// waitForExecutedGTIDSetHandler is MySQL's answer with GTID_MODE = OFF:
// 3062, after the timeout check (1210 for a negative one) and NULL set (1772).
func waitForExecutedGTIDSetHandler(args []interface{}) (interface{}, error) {
	if len(args) > 1 && args[1] != nil {
		if f, ok := toFloat64(arithmeticOperand(args[1])); ok && f < 0 {
			return nil, fmt.Errorf("Incorrect arguments to WAIT_FOR_EXECUTED_GTID_SET.") //nolint:staticcheck // MySQL's message (1210)
		}
	}
	if args[0] == nil {
		return nil, errMalformedGTIDSet("NULL")
	}
	return nil, fmt.Errorf("Cannot use WAIT_FOR_EXECUTED_GTID_SET when GTID_MODE = OFF.") //nolint:staticcheck // MySQL's message (3062)
}

func init() {
	scalarFunctionHandlers["GTID_SUBSET"] = gtidSubsetHandler
	scalarFunctionHandlers["GTID_SUBTRACT"] = gtidSubtractHandler
	scalarFunctionHandlers["WAIT_FOR_EXECUTED_GTID_SET"] = waitForExecutedGTIDSetHandler
	// Not a replica: NULL, as MySQL's SOURCE_POS_WAIT answers then.
	notReplica := func([]interface{}) (interface{}, error) { return nil, nil }
	scalarFunctionHandlers["SOURCE_POS_WAIT"] = notReplica
	scalarFunctionHandlers["MASTER_POS_WAIT"] = notReplica
}
