package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	frameTypeRecord   byte = 1
	frameTypeSnapshot byte = 2

	frameHeaderSize = 4 + 1 // length + type
	frameCRCSize    = 4
)

var errTornFrame = errors.New("torn wal frame")

func walDir(root string) string {
	return filepath.Join(root, "wal")
}

func segmentPath(root string, seq uint64) string {
	return filepath.Join(walDir(root), fmt.Sprintf("seg-%010d.log", seq))
}

// walRecord is one durable command application, frame payload for type 1.
type walRecord struct {
	CmdID     uint64
	Key       string
	Version   uint64
	TokenHash [32]byte
	DataHash  [32]byte
	Payload   []byte
}

// walWriter appends framed records to the active WAL segment.
type walWriter struct {
	root      string
	active    *os.File
	activeSeq uint64
}

func openWALWriter(root string, firstSeq uint64) (*walWriter, error) {
	if err := os.MkdirAll(walDir(root), 0o755); err != nil {
		return nil, err
	}
	w := &walWriter{root: root, activeSeq: firstSeq}
	f, err := os.OpenFile(segmentPath(root, firstSeq),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	w.active = f
	return w, nil
}

func (w *walWriter) sequence() uint64 { return w.activeSeq }

func encodeFrame(typ byte, payload []byte) []byte {
	body := make([]byte, 0, frameHeaderSize+len(payload)+frameCRCSize)
	body = binary.BigEndian.AppendUint32(body, uint32(1+len(payload)))
	body = append(body, typ)
	body = append(body, payload...)
	crc := crc32.ChecksumIEEE(body[4:])
	body = binary.BigEndian.AppendUint32(body, crc)
	return body
}

// appendBatch writes all frames and fsyncs once for the whole batch.
func (w *walWriter) appendBatch(frames [][]byte) error {
	for _, f := range frames {
		if _, err := w.active.Write(f); err != nil {
			return err
		}
	}
	return w.active.Sync()
}

func (w *walWriter) rotate() (uint64, error) {
	if err := w.active.Sync(); err != nil {
		return 0, err
	}
	if err := w.active.Close(); err != nil {
		return 0, err
	}
	w.activeSeq++
	f, err := os.OpenFile(segmentPath(w.root, w.activeSeq),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, err
	}
	w.active = f
	return w.activeSeq, nil
}

func (w *walWriter) close() error {
	if w.active == nil {
		return nil
	}
	err := w.active.Sync()
	if cerr := w.active.Close(); err == nil {
		err = cerr
	}
	w.active = nil
	return err
}

// walSegments lists WAL segment files in sequence order.
func walSegments(root string) ([]uint64, error) {
	entries, err := os.ReadDir(walDir(root))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var seqs []uint64
	for _, e := range entries {
		var seq uint64
		if _, err := fmt.Sscanf(e.Name(), "seg-%010d.log", &seq); err != nil {
			continue
		}
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs, nil
}

// readFrames returns every valid frame in a segment. A torn trailing frame
// (partial length, partial body, or CRC mismatch) terminates the segment
// silently, exactly matching what the last fsync made durable.
func readFrames(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var frames [][]byte
	off := 0
	for off < len(data) {
		if len(data)-off < frameHeaderSize {
			return frames, errTornFrame
		}
		bodyLen := int(binary.BigEndian.Uint32(data[off : off+4]))
		end := off + frameHeaderSize + bodyLen + frameCRCSize
		if bodyLen < 1 || end > len(data) {
			return frames, errTornFrame
		}
		body := data[off+4 : off+4+bodyLen]
		wantCRC := binary.BigEndian.Uint32(data[end-frameCRCSize : end])
		if crc32.ChecksumIEEE(body) != wantCRC {
			return frames, errTornFrame
		}
		frame := make([]byte, end-off)
		copy(frame, data[off:end])
		frames = append(frames, frame)
		off = end
	}
	if off > len(data) {
		return nil, io.ErrUnexpectedEOF
	}
	return frames, nil
}

func frameType(frame []byte) byte { return frame[4] }

func framePayload(frame []byte) []byte {
	bodyLen := int(binary.BigEndian.Uint32(frame[0:4]))
	return frame[5 : 4+bodyLen]
}
