package store

import (
	"encoding/gob"
	"errors"
	"io"
	"os"
	"path/filepath"
)

type objectSnapshot struct {
	Version   uint64
	CmdID     uint64
	TokenHash [32]byte
	DataHash  [32]byte
}

type lruEntrySnapshot struct {
	TokenHash [32]byte
	CmdID     uint64
	Key       string
	DataHash  [32]byte
	Version   uint64
}

// snapshotState is the compact, bounded state that replaces replay of old
// WAL segments after a checkpoint.
type snapshotState struct {
	NextCmdID  uint64
	NextWalSeq uint64
	Objects    map[string]objectSnapshot
	Recent     []lruEntrySnapshot
}

func snapshotPath(root string) string {
	return filepath.Join(root, "snap", "snap.gob")
}

func writeSnapshot(root string, st *snapshotState) error {
	dir := filepath.Join(root, "snap")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".snap-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	enc := gob.NewEncoder(tmp)
	if err := enc.Encode(st); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, snapshotPath(root)); err != nil {
		os.Remove(tmpName)
		return err
	}
	return syncDir(dir)
}

func readSnapshot(root string) (*snapshotState, error) {
	f, err := os.Open(snapshotPath(root))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var st snapshotState
	if err := gob.NewDecoder(f).Decode(&st); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	return &st, nil
}

// deleteSegmentsBefore removes WAL segments that start before seq; the
// snapshot already covers every record they contain.
func deleteSegmentsBefore(root string, seq uint64) error {
	segs, err := walSegments(root)
	if err != nil {
		return err
	}
	for _, s := range segs {
		if s >= seq {
			continue
		}
		if err := os.Remove(segmentPath(root, s)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return syncDir(walDir(root))
}
