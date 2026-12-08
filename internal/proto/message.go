package proto

import "encoding/binary"

// A frame payload is a nested TLV message:
//
//	type u8 | element_count u16 | element[element_count]
//	element: tag u8 | length u32 | value[length]
//
// Group values are themselves encoded messages, giving arbitrary nesting on
// the wire. Parsing stays linear in the number of bytes actually received and
// every bound below is checked before descending or allocating.
const (
	// MaxDepth bounds container nesting. A Go call frame still performs the
	// descent, so this must stay small enough that a hostile payload cannot
	// exhaust the goroutine stack.
	MaxDepth = 32
	// MaxElements caps the number of TLV entries at any single level.
	MaxElements = 4096
	// MaxValue caps one TLV value, including nested sub-messages.
	MaxValue = MaxFramePayload
)

// Top-level message types.
const (
	MsgPing     uint8 = 1
	MsgEcho     uint8 = 2
	MsgGroup    uint8 = 3
	MsgShutdown uint8 = 4
)

// TLV tags. Group values contain another encoded Message.
const (
	TagText  uint8 = 1
	TagBytes uint8 = 2
	TagGroup uint8 = 3
)

// Element is one decoded TLV entry. Sub is populated only for TagGroup.
type Element struct {
	Tag   uint8
	Value []byte
	Sub   *Message
}

// Message is a decoded frame body.
type Message struct {
	Type     uint8
	Elements []Element
}

const (
	msgHeaderLen  = 3
	elemHeaderLen = 5
)

// EncodeMessage serializes a message, validating every bound so callers can
// never emit a frame that the parser would reject.
func EncodeMessage(m *Message) ([]byte, error) {
	if m == nil || !validTopType(m.Type) {
		return nil, wrap("encode", ErrMalformed)
	}
	if len(m.Elements) > MaxElements {
		return nil, wrap("encode", ErrFrameTooLarge)
	}
	out := make([]byte, 0, msgHeaderLen)
	out = append(out, m.Type)
	out = binary.BigEndian.AppendUint16(out, uint16(len(m.Elements)))
	for _, el := range m.Elements {
		if !validTag(el.Tag) {
			return nil, wrap("encode", ErrMalformed)
		}
		out = append(out, el.Tag)
		switch el.Tag {
		case TagGroup:
			if el.Sub == nil {
				return nil, wrap("encode", ErrMalformed)
			}
			child, err := encodeNested(el.Sub, 1)
			if err != nil {
				return nil, err
			}
			if len(child) > MaxValue {
				return nil, wrap("encode", ErrFrameTooLarge)
			}
			out = binary.BigEndian.AppendUint32(out, uint32(len(child)))
			out = append(out, child...)
		default:
			if el.Sub != nil || len(el.Value) > MaxValue {
				return nil, wrap("encode", ErrFrameTooLarge)
			}
			out = binary.BigEndian.AppendUint32(out, uint32(len(el.Value)))
			out = append(out, el.Value...)
		}
	}
	if len(out) > MaxFramePayload {
		return nil, wrap("encode", ErrFrameTooLarge)
	}
	return out, nil
}

func encodeNested(m *Message, depth int) ([]byte, error) {
	if depth > MaxDepth {
		return nil, wrap("encode", ErrDepth)
	}
	if !validTypeForLevel(m.Type) || len(m.Elements) > MaxElements {
		return nil, wrap("encode", ErrMalformed)
	}
	out := make([]byte, 0, msgHeaderLen)
	out = append(out, m.Type)
	out = binary.BigEndian.AppendUint16(out, uint16(len(m.Elements)))
	for _, el := range m.Elements {
		if !validTag(el.Tag) {
			return nil, wrap("encode", ErrMalformed)
		}
		out = append(out, el.Tag)
		if el.Tag == TagGroup {
			if el.Sub == nil {
				return nil, wrap("encode", ErrMalformed)
			}
			child, err := encodeNested(el.Sub, depth+1)
			if err != nil {
				return nil, err
			}
			out = binary.BigEndian.AppendUint32(out, uint32(len(child)))
			out = append(out, child...)
			continue
		}
		if el.Sub != nil {
			return nil, wrap("encode", ErrMalformed)
		}
		out = binary.BigEndian.AppendUint32(out, uint32(len(el.Value)))
		out = append(out, el.Value...)
	}
	return out, nil
}

// DecodeMessage parses a frame body with hard depth, width and length caps.
func DecodeMessage(body []byte) (*Message, error) {
	m, _, err := decodeLevel(body, 0, 0)
	return m, err
}

// decodeLevel parses one message inside body[start:end]. depth 0 is the
// top-level frame body.
func decodeLevel(body []byte, start, depth int) (*Message, int, error) {
	if depth > MaxDepth {
		return nil, 0, wrap("depth", ErrDepth)
	}
	if len(body)-start < msgHeaderLen {
		return nil, 0, wrap("header", ErrTruncated)
	}
	typ := body[start]
	if depth == 0 && !validTopType(typ) {
		return nil, 0, wrap("type", ErrMalformed)
	}
	if depth > 0 && !validTypeForLevel(typ) {
		return nil, 0, wrap("type", ErrMalformed)
	}
	count := int(binary.BigEndian.Uint16(body[start+1 : start+3]))
	if count > MaxElements {
		return nil, 0, wrap("elements", ErrFrameTooLarge)
	}
	pos := start + msgHeaderLen
	elements := make([]Element, 0, count)
	for i := 0; i < count; i++ {
		if len(body)-pos < elemHeaderLen {
			return nil, 0, wrap("element", ErrTruncated)
		}
		tag := body[pos]
		if !validTag(tag) {
			return nil, 0, wrap("tag", ErrMalformed)
		}
		vlen := int(binary.BigEndian.Uint32(body[pos+1 : pos+5]))
		pos += elemHeaderLen
		if vlen > MaxValue {
			return nil, 0, wrap("value", ErrFrameTooLarge)
		}
		if vlen > len(body)-pos {
			if tag == TagGroup {
				return nil, 0, wrap("group", ErrMalformed)
			}
			return nil, 0, wrap("value", ErrTruncated)
		}
		el := Element{Tag: tag}
		if tag == TagGroup {
			child, consumed, err := decodeLevel(body, pos, depth+1)
			if err != nil {
				return nil, 0, err
			}
			if consumed != vlen {
				return nil, 0, wrap("group", ErrMalformed)
			}
			el.Sub = child
		} else {
			el.Value = body[pos : pos+vlen : pos+vlen]
		}
		elements = append(elements, el)
		pos += vlen
	}
	if depth == 0 && pos != len(body) {
		return nil, 0, wrap("trailing", ErrMalformed)
	}
	return &Message{Type: typ, Elements: elements}, pos - start, nil
}

func validTopType(t uint8) bool {
	switch t {
	case MsgPing, MsgEcho, MsgGroup, MsgShutdown:
		return true
	}
	return false
}

func validTypeForLevel(t uint8) bool {
	return t == MsgPing || t == MsgEcho || t == MsgGroup
}

func validTag(t uint8) bool {
	return t == TagText || t == TagBytes || t == TagGroup
}
