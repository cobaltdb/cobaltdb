package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type binlogApplyCommand struct{}

func (c *binlogApplyCommand) Name() string { return "binlog-apply" }
func (c *binlogApplyCommand) Run(args []string, path string, inMemory bool) {
	executed, err := runBinlogApplyCommand(args, path, inMemory)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Binlog applied to %s (executed GTIDs: %s)\n", path, executed.String())
}

func runBinlogApplyCommand(args []string, path string, inMemory bool) (*binlog.GTIDSet, error) {
	fs := flag.NewFlagSet("binlog-apply", flag.ContinueOnError)
	binlogDir := fs.String("binlog-dir", "", "Directory containing MySQL v4 binlog segments and <base>.index")
	segment := fs.String("segment", "", "Single MySQL v4 binlog segment file to replay")
	baseName := fs.String("base", "binlog", "Binlog index base name (used with -binlog-dir)")
	startPos := fs.Uint64("start-pos", 0, "Optional start byte offset (used with -segment)")
	executedStr := fs.String("executed-gtid", "", "Optional already-executed GTID set to skip (e.g. uuid:1-5)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if inMemory || path == "" || path == ":memory:" {
		return nil, fmt.Errorf("binlog-apply requires a disk database (-path <file>)")
	}
	dir := strings.TrimSpace(*binlogDir)
	seg := strings.TrimSpace(*segment)
	if (dir == "" && seg == "") || (dir != "" && seg != "") {
		return nil, fmt.Errorf("usage: cobaltdb-cli -path <db> binlog-apply (-binlog-dir <dir> [-base binlog] | -segment <file> [-start-pos N]) [-executed-gtid <set>]")
	}

	var executed *binlog.GTIDSet
	if s := strings.TrimSpace(*executedStr); s != "" {
		parsed, err := binlog.ParseGTIDSet(s)
		if err != nil {
			return nil, fmt.Errorf("invalid -executed-gtid: %w", err)
		}
		executed = parsed
	}

	openOpts, err := openOptionsWithEncryptionKey()
	if err != nil {
		return nil, fmt.Errorf("load encryption key file: %w", err)
	}

	db, err := engine.Open(path, openOpts)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if dir != "" {
		return db.ApplyBinlogDir(ctx, dir, *baseName, executed)
	}
	return db.ApplyBinlogSegment(ctx, seg, uint32(*startPos), executed)
}
