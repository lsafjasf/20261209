// Package fragreasm decodes a byte stream in which logical messages may be
// split into several frames and several frames may share one read.
package fragreasm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"time"
)

const (
	// HeaderSize is the fixed size of every frame header.
	HeaderSize = 32

	// Magic identifies the framing protocol. It is written little-endian so
	// the first four bytes on the wire are "FRGM".
	Magic uint32 = 0x4D475246

	// Version is the only encoding currently accepted.
	Version uint8 = 1

	// FlagFirst marks a fragment starting at offset zero.
	FlagFirst uint8 = 1 << 0
	// FlagLast marks a fragment ending exactly at TotalLen.
	FlagLast uint8 = 1 << 1

	flagMask uint8 = FlagFirst | FlagLast
)

var (
	// ErrClosed is returned by Feed after Close.
	ErrClosed = errors.New("fragreasm: reassembler is closed")
	// ErrBadHeader means the stream lost framing sync and cannot continue.
	ErrBadHeader = errors.New("fragreasm: malformed frame header")
	// ErrMessageTooLarge means the declared logical message exceeds the cap.
	ErrMessageTooLarge = errors.New("fragreasm: message exceeds configured limit")
	// ErrFrameTooLarge means one fragment exceeds the configured cap.
	ErrFrameTooLarge = errors.New("fragreasm: fragment exceeds configured limit")
	// ErrInvalidFragment means offsets, lengths, or flags are inconsistent.
	ErrInvalidFragment = errors.New("fragreasm: invalid fragment geometry")
	// ErrConflictingFragment means a fragment overlaps different data.
	ErrConflictingFragment = errors.New("fragreasm: conflicting fragment overlap")
	// ErrTooManyFragments bounds per-message bookkeeping.
	ErrTooManyFragments = errors.New("fragreasm: too many fragments for one message")
	// ErrPendingLimit means the per-connection reassembly budget is exhausted.
	ErrPendingLimit = errors.New("fragreasm: reassembly budget exhausted")
	// ErrQueueOverflow is the drop reason for the oldest complete-less message.
	ErrQueueOverflow = errors.New("fragreasm: incomplete message evicted by queue bound")
	// ErrFragmentTimeout is the drop reason for expired fragments.
	ErrFragmentTimeout = errors.New("fragreasm: incomplete message timed out")
	// ErrConnectionClosed is the drop reason used by Close for leftovers.
	ErrConnectionClosed = errors.New("fragreasm: connection closed with incomplete message")
)

// FrameHeader describes one application frame. TotalLen is the size of the
// whole logical message, while FragmentOffset and FragmentLen describe the
// payload carried by this frame.
type FrameHeader struct {
	Flags          uint8
	MessageID      uint64
	TotalLen       uint32
	FragmentOffset uint32
	FragmentLen    uint32
}

// First reports whether this frame starts the logical message.
func (h FrameHeader) First() bool { return h.Flags&FlagFirst != 0 }

// Last reports whether this frame ends the logical message.
func (h FrameHeader) Last() bool { return h.Flags&FlagLast != 0 }

// EncodeFrame creates one frame. Flags are inferred from offset and length.
func EncodeFrame(id uint64, totalLen, offset uint32, payload []byte) ([]byte, error) {
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("fragreasm: payload exceeds uint32 length")
	}
	fragLen := uint32(len(payload))
	if totalLen == 0 {
		if offset != 0 || fragLen != 0 {
			return nil, ErrInvalidFragment
		}
	} else {
		if fragLen == 0 || offset > totalLen || fragLen > totalLen-offset {
			return nil, ErrInvalidFragment
		}
	}
	var flags uint8
	if offset == 0 {
		flags |= FlagFirst
	}
	if uint64(offset)+uint64(fragLen) == uint64(totalLen) {
		flags |= FlagLast
	}
	out := make([]byte, HeaderSize+len(payload))
	writeHeader(out[:HeaderSize], FrameHeader{
		Flags:          flags,
		MessageID:      id,
		TotalLen:       totalLen,
		FragmentOffset: offset,
		FragmentLen:    fragLen,
	})
	copy(out[HeaderSize:], payload)
	return out, nil
}

// FragmentMessage splits payload into frames no larger than maxFragment.
// It returns the encoded frames in order. maxFragment must be positive.
func FragmentMessage(id uint64, payload []byte, maxFragment int) ([][]byte, error) {
	if maxFragment <= 0 {
		return nil, fmt.Errorf("fragreasm: maxFragment must be positive")
	}
	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("fragreasm: payload exceeds uint32 length")
	}
	total := uint32(len(payload))
	if total == 0 {
		frame, err := EncodeFrame(id, 0, 0, nil)
		if err != nil {
			return nil, err
		}
		return [][]byte{frame}, nil
	}
	count := (len(payload) + maxFragment - 1) / maxFragment
	frames := make([][]byte, 0, count)
	for off := 0; off < len(payload); off += maxFragment {
		end := off + maxFragment
		if end > len(payload) {
			end = len(payload)
		}
		frame, err := EncodeFrame(id, total, uint32(off), payload[off:end])
		if err != nil {
			return nil, err
		}
		frames = append(frames, frame)
	}
	return frames, nil
}

func writeHeader(dst []byte, h FrameHeader) {
	binary.LittleEndian.PutUint32(dst[0:4], Magic)
	dst[4] = Version
	dst[5] = h.Flags
	binary.LittleEndian.PutUint16(dst[6:8], HeaderSize)
	binary.LittleEndian.PutUint64(dst[8:16], h.MessageID)
	binary.LittleEndian.PutUint32(dst[16:20], h.TotalLen)
	binary.LittleEndian.PutUint32(dst[20:24], h.FragmentOffset)
	binary.LittleEndian.PutUint32(dst[24:28], h.FragmentLen)
	binary.LittleEndian.PutUint32(dst[28:32], crc32.ChecksumIEEE(dst[:28]))
}

func decodeHeader(src []byte) (FrameHeader, error) {
	if len(src) != HeaderSize {
		return FrameHeader{}, ErrBadHeader
	}
	if binary.LittleEndian.Uint32(src[0:4]) != Magic {
		return FrameHeader{}, fmt.Errorf("%w: bad magic", ErrBadHeader)
	}
	if src[4] != Version {
		return FrameHeader{}, fmt.Errorf("%w: unsupported version %d", ErrBadHeader, src[4])
	}
	if binary.LittleEndian.Uint16(src[6:8]) != HeaderSize {
		return FrameHeader{}, fmt.Errorf("%w: bad header length", ErrBadHeader)
	}
	if want := crc32.ChecksumIEEE(src[:28]); want != binary.LittleEndian.Uint32(src[28:32]) {
		return FrameHeader{}, fmt.Errorf("%w: header checksum mismatch", ErrBadHeader)
	}
	h := FrameHeader{
		Flags:          src[5],
		MessageID:      binary.LittleEndian.Uint64(src[8:16]),
		TotalLen:       binary.LittleEndian.Uint32(src[16:20]),
		FragmentOffset: binary.LittleEndian.Uint32(src[20:24]),
		FragmentLen:    binary.LittleEndian.Uint32(src[24:28]),
	}
	if h.Flags&^flagMask != 0 {
		return FrameHeader{}, fmt.Errorf("%w: unknown flags", ErrBadHeader)
	}
	return h, nil
}

// Message is one fully reassembled logical message. Data is owned by the
// handler after delivery and is never modified by the reassembler.
type Message struct {
	ID   uint64
	Data []byte
}

// DropInfo explains why an incomplete message was released without delivery.
type DropInfo struct {
	MessageID uint64
	TotalLen  uint32
	Covered   uint32
	Reason    error
	At        time.Time
}

// Handler receives complete messages and drop notifications. It is called
// synchronously by Feed, Sweep, or Close. A handler must not call back into
// the same Reassembler and must not panic.
type Handler interface {
	OnMessage(Message) error
	OnDrop(DropInfo)
}

// FuncHandler adapts two functions to Handler. OnDrop may be nil.
type FuncHandler struct {
	OnMessageFunc func(Message) error
	OnDropFunc    func(DropInfo)
}

// OnMessage calls f.OnMessageFunc when set.
func (f FuncHandler) OnMessage(m Message) error {
	if f.OnMessageFunc == nil {
		return nil
	}
	return f.OnMessageFunc(m)
}

// OnDrop calls f.OnDropFunc when set.
func (f FuncHandler) OnDrop(d DropInfo) {
	if f.OnDropFunc != nil {
		f.OnDropFunc(d)
	}
}
