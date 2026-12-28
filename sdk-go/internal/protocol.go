package internal

import (
	"encoding/binary"
	"fmt"
)

const (
	MessageTypeProduced int16 = iota
	MessageTypeFetch
	MessageTypeMetadata
	MessageTypeCommitOffset
	MessageTypeFetchOffset
)

// SerializeMessage serializes a message using the shared six-byte frame header.
func SerializeMessage(msgType int16, data []byte) ([]byte, error) {
	if uint64(len(data)) > 0xffffffff {
		return nil, fmt.Errorf("message body exceeds protocol limit")
	}
	result := make([]byte, 6+len(data))
	binary.BigEndian.PutUint16(result[:2], uint16(msgType))
	binary.BigEndian.PutUint32(result[2:6], uint32(len(data)))
	copy(result[6:], data)
	return result, nil
}

// DeserializeMessage deserializes a complete framed message.
func DeserializeMessage(data []byte) (int16, []byte, error) {
	if len(data) < 6 {
		return 0, nil, fmt.Errorf("message too short: %d bytes", len(data))
	}
	length := binary.BigEndian.Uint32(data[2:6])
	if uint64(length) != uint64(len(data)-6) {
		return 0, nil, fmt.Errorf("message length mismatch: expected %d bytes, got %d",
			length, len(data)-6)
	}
	return int16(binary.BigEndian.Uint16(data[:2])), data[6:], nil
}

// SerializeProduceRequest encodes one message for the Produce request.
func SerializeProduceRequest(topic string, partition int32, key, value []byte) ([]byte, error) {
	buf := make([]byte, 0, 2+len(topic)+4+4+len(key)+4+len(value))
	var err error
	buf, err = appendStringU16(buf, topic)
	if err != nil {
		return nil, err
	}
	buf = appendInt32(buf, partition)
	buf, err = appendBytesU32(buf, key)
	if err != nil {
		return nil, err
	}
	buf, err = appendBytesU32(buf, value)
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// SerializeFetchRequest encodes one Fetch request.
func SerializeFetchRequest(topic string, partition int32, offset int64) ([]byte, error) {
	buf, err := appendStringU16(nil, topic)
	if err != nil {
		return nil, err
	}
	buf = appendInt32(buf, partition)
	buf = appendInt64(buf, offset)
	return buf, nil
}

// SerializeCommitOffsetRequest encodes a durable consumer offset commit.
func SerializeCommitOffsetRequest(groupID, topic string, partition int32, offset int64) ([]byte, error) {
	buf, err := appendStringU16(nil, groupID)
	if err != nil {
		return nil, err
	}
	buf, err = appendStringU16(buf, topic)
	if err != nil {
		return nil, err
	}
	buf = appendInt32(buf, partition)
	buf = appendInt64(buf, offset)
	return buf, nil
}

// SerializeFetchOffsetRequest encodes a consumer offset lookup.
func SerializeFetchOffsetRequest(groupID, topic string, partition int32) ([]byte, error) {
	buf, err := appendStringU16(nil, groupID)
	if err != nil {
		return nil, err
	}
	buf, err = appendStringU16(buf, topic)
	if err != nil {
		return nil, err
	}
	buf = appendInt32(buf, partition)
	return buf, nil
}

// DeserializeProduceResponse unpacks a produce response.
func DeserializeProduceResponse(data []byte) (partition int32, offset int64, errCode int16, err error) {
	if len(data) != 14 {
		return 0, 0, 0, fmt.Errorf("invalid produce response length: %d", len(data))
	}
	partition = int32(binary.BigEndian.Uint32(data[:4]))
	offset = int64(binary.BigEndian.Uint64(data[4:12]))
	errCode = int16(binary.BigEndian.Uint16(data[12:14]))
	return partition, offset, errCode, nil
}

// DeserializeFetchResponse unpacks one fetched message and its offset.
func DeserializeFetchResponse(data []byte) (offset int64, found bool, key, value []byte, errCode int16, err error) {
	if len(data) < 19 {
		return 0, false, nil, nil, 0, fmt.Errorf("response too short: %d bytes", len(data))
	}
	offset = int64(binary.BigEndian.Uint64(data[:8]))
	found = data[8] == 1
	if data[8] > 1 {
		return 0, false, nil, nil, 0, fmt.Errorf("invalid fetch response message flag")
	}
	cursor := 9
	key, cursor, err = readBytesU32(data, cursor)
	if err != nil {
		return 0, false, nil, nil, 0, err
	}
	value, cursor, err = readBytesU32(data, cursor)
	if err != nil {
		return 0, false, nil, nil, 0, err
	}
	if cursor+2 != len(data) {
		return 0, false, nil, nil, 0, fmt.Errorf("invalid fetch response length")
	}
	errCode = int16(binary.BigEndian.Uint16(data[cursor:]))
	return offset, found, key, value, errCode, nil
}

// DeserializeOffsetResponse decodes the status returned by an offset commit.
func DeserializeOffsetResponse(data []byte) (int16, error) {
	if len(data) != 2 {
		return 0, fmt.Errorf("invalid offset response length: %d", len(data))
	}
	return int16(binary.BigEndian.Uint16(data)), nil
}

// DeserializeFetchOffsetResponse decodes a committed offset and its status.
func DeserializeFetchOffsetResponse(data []byte) (int64, int16, error) {
	if len(data) != 10 {
		return 0, 0, fmt.Errorf("invalid fetch-offset response length: %d", len(data))
	}
	return int64(binary.BigEndian.Uint64(data[:8])),
		int16(binary.BigEndian.Uint16(data[8:])), nil
}

func appendStringU16(buf []byte, value string) ([]byte, error) {
	if len(value) > 0xffff {
		return nil, fmt.Errorf("string exceeds protocol limit")
	}
	buf = append(buf, byte(len(value)>>8), byte(len(value)))
	return append(buf, value...), nil
}

func appendBytesU32(buf, value []byte) ([]byte, error) {
	if uint64(len(value)) > 0xffffffff {
		return nil, fmt.Errorf("byte field exceeds protocol limit")
	}
	buf = append(buf, byte(len(value)>>24), byte(len(value)>>16),
		byte(len(value)>>8), byte(len(value)))
	return append(buf, value...), nil
}

func appendInt32(buf []byte, value int32) []byte {
	var encoded [4]byte
	binary.BigEndian.PutUint32(encoded[:], uint32(value))
	return append(buf, encoded[:]...)
}

func appendInt64(buf []byte, value int64) []byte {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], uint64(value))
	return append(buf, encoded[:]...)
}

func readBytesU32(data []byte, cursor int) ([]byte, int, error) {
	if cursor+4 > len(data) {
		return nil, cursor, fmt.Errorf("incomplete byte field length")
	}
	length := binary.BigEndian.Uint32(data[cursor : cursor+4])
	cursor += 4
	if uint64(length) > uint64(len(data)-cursor) {
		return nil, cursor, fmt.Errorf("incomplete byte field")
	}
	end := cursor + int(length)
	return data[cursor:end], end, nil
}
