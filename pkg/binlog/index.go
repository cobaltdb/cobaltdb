package binlog

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ListSegments reads <dir>/<baseName>.index (default baseName "binlog") and
// returns the ordered slice of segment basenames.
func ListSegments(dir, baseName string) ([]string, error) {
	if dir == "" {
		return nil, fmt.Errorf("binlog dir is required")
	}
	if baseName == "" {
		baseName = "binlog"
	}
	indexPath := filepath.Join(dir, baseName+".index")
	data, err := os.ReadFile(indexPath) // #nosec G304 -- caller specifies binlog directory.
	if err != nil {
		return nil, err
	}
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		name := strings.TrimSpace(line)
		if name == "" {
			continue
		}
		if strings.Contains(name, "/") || strings.Contains(name, "\\") || strings.Contains(name, "..") || filepath.Base(name) != name {
			return nil, fmt.Errorf("invalid binlog segment name %q in index", name)
		}
		out = append(out, name)
	}
	return out, nil
}

// StreamIndex streams verified events across every segment listed in
// <dir>/<baseName>.index in order, invoking emit with the segment name and
// event. Already-executed GTIDs in skip are omitted from emission.
func StreamIndex(dir, baseName string, skip *GTIDSet, emit func(segment string, ev Event) error) error {
	segments, err := ListSegments(dir, baseName)
	if err != nil {
		return err
	}
	for _, seg := range segments {
		segPath := filepath.Join(dir, seg)
		if err := StreamEvents(segPath, 0, skip, func(ev Event) error {
			return emit(seg, ev)
		}); err != nil {
			return fmt.Errorf("segment %s: %w", seg, err)
		}
	}
	return nil
}
