package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// ObjectHeader is the durable metadata prefix of every on-disk object.
//
// The header is the recovery-time fencing token: an old WAL record that
// reapplies to an object already carrying an equal-or-higher version cannot
// overwrite the current correct content.
type ObjectHeader struct {
	Version   uint64
	CmdID     uint64
	TokenHash [32]byte
	DataHash  [32]byte
}

const (
	objectMagic = 0x4F424A31 // "OBJ1"
	headerSize  = 8 + 8 + 8 + 32 + 32
)

var (
	errObjectMissing = errors.New("object not found")
	errObjectCorrupt = errors.New("object corrupt")
)

func objectPath(root, key string) string {
	sum := sha256.Sum256([]byte(key))
	name := fmt.Sprintf("%x.obj", sum[:])
	return filepath.Join(root, "objects", name[:2], name)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func encodeHeader(h ObjectHeader) []byte {
	buf := make([]byte, headerSize)
	binary.BigEndian.PutUint32(buf[0:4], objectMagic)
	binary.BigEndian.PutUint64(buf[8:16], h.Version)
	binary.BigEndian.PutUint64(buf[16:24], h.CmdID)
	copy(buf[24:56], h.TokenHash[:])
	copy(buf[56:88], h.DataHash[:])
	return buf
}

func decodeHeader(buf []byte) (ObjectHeader, error) {
	if len(buf) < headerSize || binary.BigEndian.Uint32(buf[0:4]) != objectMagic {
		return ObjectHeader{}, errObjectCorrupt
	}
	h := ObjectHeader{
		Version: binary.BigEndian.Uint64(buf[8:16]),
		CmdID:   binary.BigEndian.Uint64(buf[16:24]),
	}
	copy(h.TokenHash[:], buf[24:56])
	copy(h.DataHash[:], buf[56:88])
	return h, nil
}

// readObject returns the stored header and payload for key.
func readObject(root, key string) (ObjectHeader, []byte, error) {
	path := objectPath(root, key)
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return ObjectHeader{}, nil, errObjectMissing
		}
		return ObjectHeader{}, nil, err
	}
	h, err := decodeHeader(raw)
	if err != nil {
		return ObjectHeader{}, nil, err
	}
	return h, raw[headerSize:], nil
}

// fenceOutcome describes what an attempted durable write must do.
type fenceOutcome int

const (
	fenceApply         fenceOutcome = iota // genuinely new content: write the object
	fenceSkipDuplicate                     // identical content already visible
	fenceSkipStale                         // same token, different content: reject
)

// evaluateFence compares a pending write against the object on disk using
// content identity and the idempotency token rather than a pre-assigned
// version number. Retries get fresh version allocations too, so version
// comparison alone cannot tell a duplicate from a genuine new write.
func evaluateFence(root, key string, tokenHash, dataHash [32]byte) (fenceOutcome, error) {
	current, _, err := readObject(root, key)
	if errors.Is(err, errObjectMissing) {
		return fenceApply, nil
	}
	if err != nil {
		return 0, err
	}
	if current.DataHash == dataHash {
		// Same bytes are already durable, even if the original token has
		// aged out of the bounded dedup table.
		return fenceSkipDuplicate, nil
	}
	if current.TokenHash == tokenHash {
		// A token that previously wrote different content cannot recycle
		// onto this object; keep the established version safe.
		return fenceSkipStale, nil
	}
	return fenceApply, nil
}

// installObject writes header+payload to a unique temp file and atomically
// renames it into place. The containing directory is fsynced so the rename
// survives power loss.
func installObject(root, key string, h ObjectHeader, payload []byte) error {
	path := objectPath(root, key)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}

	if _, err := tmp.Write(encodeHeader(h)); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(payload); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return syncDir(dir)
}

// objectPayloadEqual reports whether the stored payload matches want.
func objectPayloadEqual(root, key string, want []byte) (bool, error) {
	_, payload, err := readObject(root, key)
	if err != nil {
		return false, err
	}
	return bytes.Equal(payload, want), nil
}
