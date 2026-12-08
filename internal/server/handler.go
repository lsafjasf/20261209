package server

import "binsafe/internal/proto"

// handleMessage turns a validated request into a bounded response. Echo
// replies reuse the request bytes; ping/group return a small fixed body. All
// outputs go through EncodeMessage, so response size stays within frame caps.
func handleMessage(msg *proto.Message) *proto.Message {
	switch msg.Type {
	case proto.MsgPing:
		return &proto.Message{
			Type: proto.MsgPing,
			Elements: []proto.Element{
				{Tag: proto.TagText, Value: []byte("pong")},
			},
		}
	case proto.MsgEcho:
		// Echo back exactly the validated elements. Deeply nested groups have
		// already been flattened by the decoder within MaxDepth.
		return &proto.Message{Type: proto.MsgEcho, Elements: msg.Elements}
	case proto.MsgGroup:
		return &proto.Message{
			Type: proto.MsgGroup,
			Elements: []proto.Element{
				{Tag: proto.TagText, Value: []byte("group-accepted")},
			},
		}
	default:
		return &proto.Message{
			Type:     proto.MsgPing,
			Elements: []proto.Element{{Tag: proto.TagText, Value: []byte("ok")}},
		}
	}
}

func encodePong() []byte {
	payload, err := proto.EncodeMessage(&proto.Message{
		Type:     proto.MsgPing,
		Elements: []proto.Element{{Tag: proto.TagText, Value: []byte("pong")}},
	})
	if err != nil {
		return nil
	}
	return payload
}
