package store

import (
	"bytes"
	"container/list"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"
)

// Open creates or recovers a store rooted at dir.
func Open(dir string, cfg Config) (*Store, error) {
	if cfg.MaxRecent <= 0 || cfg.MaxBatch <= 0 ||
		cfg.SnapshotEvery <= 0 || cfg.BatchMaxWait <= 0 {
		return nil, errors.New("invalid store config")
	}
	for _, sub := range []string{"objects", "wal", "snap"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, err
		}
	}
	s := &Store{
		root:     dir,
		cfg:      cfg,
		objects:  make(map[string]*objectMeta),
		recent:   make(map[[32]byte]*lruEntry),
		lru:      list.New(),
		inflight: make(map[[32]byte]*pending),
		wake:     make(chan struct{}, 1),
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	segs, err := walSegments(dir)
	if err != nil {
		return nil, err
	}
	nextWalSeq := uint64(1)
	if len(segs) > 0 {
		nextWalSeq = segs[len(segs)-1]
	}
	w, err := openWALWriter(dir, nextWalSeq)
	if err != nil {
		return nil, err
	}
	s.wal = w
	s.wg.Add(1)
	go s.committer()
	return s, nil
}

func (s *Store) recover() error {
	snap, err := readSnapshot(s.root)
	if err != nil {
		return err
	}
	startSeg := uint64(1)
	if snap != nil {
		s.nextID = snap.NextCmdID
		startSeg = snap.NextWalSeq
		for key, o := range snap.Objects {
			s.objects[key] = &objectMeta{
				version:   o.Version,
				cmdID:     o.CmdID,
				tokenHash: o.TokenHash,
				dataHash:  o.DataHash,
			}
		}
		for _, e := range snap.Recent {
			ent := &lruEntry{
				tokenHash: e.TokenHash,
				key:       e.Key,
				dataHash:  e.DataHash,
				version:   e.Version,
				cmdID:     e.CmdID,
			}
			ent.elem = s.lru.PushBack(ent)
			s.recent[e.TokenHash] = ent
		}
	}
	segs, err := walSegments(s.root)
	if err != nil {
		return err
	}
	for _, seq := range segs {
		if seq < startSeg {
			continue
		}
		frames, ferr := readFrames(segmentPath(s.root, seq))
		if ferr != nil && !errors.Is(ferr, errTornFrame) {
			return ferr
		}
		for _, frame := range frames {
			if frameType(frame) != frameTypeRecord {
				continue
			}
			var rec walRecord
			if err := gob.NewDecoder(
				bytes.NewReader(framePayload(frame))).Decode(&rec); err != nil {
				return err
			}
			if err := s.replayRecord(rec); err != nil {
				return err
			}
		}
	}
	return nil
}

// replayRecord re-applies one durable record through the same fence used by
// the live path, so recovery can never turn a duplicate into a second write
// and can never let an older version overwrite a newer object.
func (s *Store) replayRecord(rec walRecord) error {
	if rec.CmdID >= s.nextID {
		s.nextID = rec.CmdID + 1
	}
	if _, ok := s.recent[rec.TokenHash]; ok {
		return nil
	}
	outcome, err := evaluateFence(s.root, rec.Key,
		rec.TokenHash, rec.DataHash)
	if err != nil {
		return err
	}
	if outcome == fenceApply {
		hdr := ObjectHeader{
			Version:   rec.Version,
			CmdID:     rec.CmdID,
			TokenHash: rec.TokenHash,
			DataHash:  rec.DataHash,
		}
		if err := installObject(s.root, rec.Key, hdr, rec.Payload); err != nil {
			return err
		}
		s.visibleWrites.Add(1)
		s.objects[rec.Key] = &objectMeta{
			version:   rec.Version,
			cmdID:     rec.CmdID,
			tokenHash: rec.TokenHash,
			dataHash:  rec.DataHash,
		}
	}
	s.rememberLocked(rec.TokenHash, rec.Key, rec.DataHash,
		rec.Version, rec.CmdID)
	return nil
}
