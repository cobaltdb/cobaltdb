// Package binlog provides MySQL-compatible GTID tracking and (in follow-up
// slices documented in docs/BINLOG_GTID_DESIGN.md) v4 binary log writing.
package binlog

import (
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// GTIDInterval represents an inclusive range [Start, End] of transaction
// sequence numbers (GNOs >= 1) for a single server UUID.
type GTIDInterval struct {
	Start uint64
	End   uint64
}

// GTIDSet tracks executed transaction GNOs per server UUID in canonical
// MySQL interval format ("<uuid>:1-5:7"). Safe for concurrent use.
type GTIDSet struct {
	mu      sync.Mutex
	entries map[string][]GTIDInterval
}

// NewGTIDSet returns an empty GTIDSet.
func NewGTIDSet() *GTIDSet {
	return &GTIDSet{entries: make(map[string][]GTIDInterval)}
}

// ParseGTIDSet parses a canonical MySQL GTID set string such as
// "11111111-2222-3333-4444-555555555555:1-5:7,aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1".
func ParseGTIDSet(spec string) (*GTIDSet, error) {
	set := NewGTIDSet()
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return set, nil
	}
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.Split(entry, ":")
		if len(parts) < 2 {
			return nil, fmt.Errorf("invalid GTID set entry %q", entry)
		}
		uuid := strings.ToLower(strings.TrimSpace(parts[0]))
		if uuid == "" {
			return nil, fmt.Errorf("empty UUID in GTID set entry %q", entry)
		}
		if len(uuid) != 36 || uuid[8] != '-' || uuid[13] != '-' || uuid[18] != '-' || uuid[23] != '-' {
			return nil, fmt.Errorf("invalid UUID in GTID set entry %q", entry)
		}
		decoded, err := hex.DecodeString(strings.ReplaceAll(uuid, "-", ""))
		if err != nil || len(decoded) != 16 {
			return nil, fmt.Errorf("invalid UUID in GTID set entry %q", entry)
		}

		for _, rng := range parts[1:] {
			rng = strings.TrimSpace(rng)
			if startStr, endStr, hasDash := strings.Cut(rng, "-"); hasDash {
				start, err := strconv.ParseUint(startStr, 10, 64)
				if err != nil || start == 0 {
					return nil, fmt.Errorf("invalid GTID range start %q", rng)
				}
				end, err := strconv.ParseUint(endStr, 10, 64)
				if err != nil || end < start {
					return nil, fmt.Errorf("invalid GTID range end %q", rng)
				}
				set.entries[uuid] = addInterval(set.entries[uuid], GTIDInterval{Start: start, End: end})
			} else {
				gno, err := strconv.ParseUint(rng, 10, 64)
				if err != nil || gno == 0 {
					return nil, fmt.Errorf("invalid GTID sequence %q", rng)
				}
				set.entries[uuid] = addInterval(set.entries[uuid], GTIDInterval{Start: gno, End: gno})
			}
		}
	}
	return set, nil
}

// Add records a single transaction (serverUUID, gno). Zero GNOs and empty
// UUIDs are ignored. Adjacent and overlapping intervals are coalesced.
func (s *GTIDSet) Add(serverUUID string, gno uint64) {
	if s == nil || serverUUID == "" || gno == 0 {
		return
	}
	uuid := strings.ToLower(serverUUID)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[uuid] = addInterval(s.entries[uuid], GTIDInterval{Start: gno, End: gno})
}

// Contains reports whether (serverUUID, gno) is present in the set.
func (s *GTIDSet) Contains(serverUUID string, gno uint64) bool {
	if s == nil || serverUUID == "" || gno == 0 {
		return false
	}
	uuid := strings.ToLower(serverUUID)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, iv := range s.entries[uuid] {
		if gno < iv.Start {
			return false
		}
		if gno <= iv.End {
			return true
		}
	}
	return false
}

// LastGNO returns the highest recorded GNO for serverUUID, or 0 if none exist.
func (s *GTIDSet) LastGNO(serverUUID string) uint64 {
	if s == nil || serverUUID == "" {
		return 0
	}
	uuid := strings.ToLower(serverUUID)
	s.mu.Lock()
	defer s.mu.Unlock()
	ivs := s.entries[uuid]
	if len(ivs) == 0 {
		return 0
	}
	return ivs[len(ivs)-1].End
}

// Snapshot returns a copy of all UUID -> interval slices in the set.
func (s *GTIDSet) Snapshot() map[string][]GTIDInterval {
	out := make(map[string][]GTIDInterval)
	if s == nil {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for u, ivs := range s.entries {
		if len(ivs) == 0 {
			continue
		}
		cp := make([]GTIDInterval, len(ivs))
		copy(cp, ivs)
		out[u] = cp
	}
	return out
}

// String formats the set in MySQL's canonical @@gtid_executed representation.
func (s *GTIDSet) String() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) == 0 {
		return ""
	}
	uuids := make([]string, 0, len(s.entries))
	for u := range s.entries {
		uuids = append(uuids, u)
	}
	sort.Strings(uuids)
	parts := make([]string, 0, len(uuids))
	for _, u := range uuids {
		ivs := s.entries[u]
		if len(ivs) == 0 {
			continue
		}
		var b strings.Builder
		b.WriteString(u)
		for _, iv := range ivs {
			b.WriteByte(':')
			if iv.Start == iv.End {
				fmt.Fprintf(&b, "%d", iv.Start)
			} else {
				fmt.Fprintf(&b, "%d-%d", iv.Start, iv.End)
			}
		}
		parts = append(parts, b.String())
	}
	return strings.Join(parts, ",")
}

// addInterval inserts iv into a sorted, disjoint, non-adjacent slice of
// intervals and merges any overlapping or adjacent ranges.
func addInterval(ivs []GTIDInterval, iv GTIDInterval) []GTIDInterval {
	if len(ivs) == 0 {
		return []GTIDInterval{iv}
	}
	ivs = append(ivs, iv)
	sort.Slice(ivs, func(i, j int) bool {
		if ivs[i].Start != ivs[j].Start {
			return ivs[i].Start < ivs[j].Start
		}
		return ivs[i].End < ivs[j].End
	})
	out := ivs[:0]
	cur := ivs[0]
	for _, next := range ivs[1:] {
		if next.Start <= cur.End || next.Start == cur.End+1 {
			if next.End > cur.End {
				cur.End = next.End
			}
			continue
		}
		out = append(out, cur)
		cur = next
	}
	out = append(out, cur)
	return out
}

// GTIDAllocator issues monotonic GNOs for a single server UUID starting after
// the highest previously executed GNO.
type GTIDAllocator struct {
	mu   sync.Mutex
	uuid string
	next uint64
}

// NewGTIDAllocator creates an allocator for serverUUID starting after lastGNO.
func NewGTIDAllocator(serverUUID string, lastGNO uint64) *GTIDAllocator {
	return &GTIDAllocator{
		uuid: strings.ToLower(serverUUID),
		next: lastGNO,
	}
}

// Next reserves and returns the next GTID string ("<uuid>:<gno>") and its GNO.
func (a *GTIDAllocator) Next() (string, uint64) {
	a.mu.Lock()
	a.next++
	gno := a.next
	a.mu.Unlock()
	return fmt.Sprintf("%s:%d", a.uuid, gno), gno
}
