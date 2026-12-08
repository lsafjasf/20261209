package proto

import (
	"encoding/binary"
	"hash/crc32"
	"io"
)

// Wire framing, all integers big-endian:
//
//	magic[4] "BISF" | version u8 | flags u8 | payload_len u32
//	payload[payload_len]
//	crc32 u32   (IEEE CRC over every preceding byte)
//
// The length prefix is the only place a buffer size is derived from the
// network, and it is validated against MaxFramePayload before any allocation
// of that size happens.
const (
	Magic        = "BISF"
	Version      = 1
	HeaderSize   = 10
	ChecksumSize = 4

	// MaxFramePayload caps the largest single frame body. Anything bigger is
	// rejected at the length-prefix stage, so hostile lengths never turn into
	// allocations.
	MaxFramePayload = 1 << 20 // 1 MiB
)

// Allocator lets the server charge frame buffers against a global memory
// budget before the bytes exist. A nil Allocator falls back to plain make.
type Allocator struct {
	Alloc func(size int) ([]byte, error)
	Free  func(buf []byte)
}

var crcTable = crc32.MakeTable(crc32.IEEE)

// WriteFrame encodes one payload into a self-checking frame.
func WriteFrame(w io.Writer, flags uint8, payload []byte) error {
	if len(payload) > MaxFramePayload {
		return wrap("write", ErrFrameTooLarge)
	}
	header := make([]byte, HeaderSize)
	copy(header[0:4], Magic)
	header[4] = Version
	header[5] = flags
	binary.BigEndian.PutUint32(header[6:10], uint32(len(payload)))

	hasher := crc32.New(crcTable)
	hasher.Write(header)
	hasher.Write(payload)
	trailer := make([]byte, ChecksumSize)
	binary.BigEndian.PutUint32(trailer, hasher.Sum32())

	if _, err := w.Write(header); err != nil {
		return wrap("write", err)
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return wrap("write", err)
		}
	}
	if _, err := w.Write(trailer); err != nil {
		return wrap("write", err)
	}
	return nil
}

// ReadFrame consumes exactly one frame. A clean idle connection returns
// io.EOF; every other short read becomes ErrTruncated. Declared lengths are
// validated before allocation and the checksum is verified before return.
func ReadFrame(r io.Reader, alloc *Allocator) (payload []byte, flags uint8, err error) {
	header := make([]byte, HeaderSize)
	if _, err = io.ReadFull(r, header); err != nil {
		if err == io.EOF {
			return nil, 0, io.EOF
		}
		if err == io.ErrUnexpectedEOF {
			return nil, 0, wrap("header", ErrTruncated)
		}
		return nil, 0, wrap("header", err)
	}

	if string(header[0:4]) != Magic {
		return nil, 0, wrap("magic", ErrMalformed)
	}
	if header[4] != Version {
		return nil, 0, wrap("version", ErrMalformed)
	}
	flags = header[5]
	bodyLen := int(binary.BigEndian.Uint32(header[6:10]))
	if bodyLen > MaxFramePayload {
		return nil, 0, wrap("length", ErrFrameTooLarge)
	}

	var body []byte
	if alloc != nil && alloc.Alloc != nil {
		body, err = alloc.Alloc(bodyLen)
		if err != nil {
			return nil, 0, wrap("alloc", err)
		}
	} else {
		body = make([]byte, bodyLen)
	}
	release := func() {
		if alloc != nil && alloc.Free != nil {
			alloc.Free(body)
		}
	}

	if bodyLen > 0 {
		if _, err = io.ReadFull(r, body); err != nil {
			release()
			if err == io.ErrUnexpectedEOF || err == io.EOF {
				return nil, 0, wrap("body", ErrTruncated)
			}
			return nil, 0, wrap("body", err)
		}
	}

	trailer := make([]byte, ChecksumSize)
	if _, err = io.ReadFull(r, trailer); err != nil {
		release()
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return nil, 0, wrap("crc", ErrTruncated)
		}
		return nil, 0, wrap("crc", err)
	}

	hasher := crc32.New(crcTable)
	hasher.Write(header)
	hasher.Write(body)
	if hasher.Sum32() != binary.BigEndian.Uint32(trailer) {
		release()
		return nil, 0, wrap("crc", ErrMalformed)
	}
	return body, flags, nil
}
