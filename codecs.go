package whitewater

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// Codec is a bidirectional object ↔ wire-bytes serialization — the
// wire always carries raw bytes; a Codec keeps that plumbing inside
// the SDK so application code works with its own types:
//
//	orders, _ := whitewater.FeedOfDomain(shop, "events",
//	    whitewater.StringCodec(), whitewater.JSONCodec[Order]())
//	writer, _ := orders.Writer(ctx, "ingest")
//	writer.Append(ctx, "order-1", order)          // encoded for you
//
// StringCodec for text keys/payloads, BytesCodec for raw binary,
// JSONCodec for any encoding/json-mapped type, and FuncCodec for
// anything else (protobuf, msgpack, application framing).
type Codec[T any] interface {
	Encode(value T) ([]byte, error)
	Decode(data []byte) (T, error)
}

type stringCodec struct{}

func (stringCodec) Encode(value string) ([]byte, error) { return []byte(value), nil }
func (stringCodec) Decode(data []byte) (string, error)  { return string(data), nil }

type bytesCodec struct{}

func (bytesCodec) Encode(value []byte) ([]byte, error) { return value, nil }
func (bytesCodec) Decode(data []byte) ([]byte, error)  { return data, nil }

type jsonCodec[T any] struct{}

func (jsonCodec[T]) Encode(value T) ([]byte, error) {
	return json.Marshal(value)
}

func (jsonCodec[T]) Decode(data []byte) (T, error) {
	var value T
	err := json.Unmarshal(data, &value)
	return value, err
}

type funcCodec[T any] struct {
	encode func(T) ([]byte, error)
	decode func([]byte) (T, error)
}

func (f funcCodec[T]) Encode(value T) ([]byte, error) { return f.encode(value) }
func (f funcCodec[T]) Decode(data []byte) (T, error)  { return f.decode(data) }

// StringCodec is UTF-8 text — the common case for keys and JSON/text
// payloads.
func StringCodec() Codec[string] { return stringCodec{} }

// BytesCodec is the identity codec — raw bytes through to the wire.
func BytesCodec() Codec[[]byte] { return bytesCodec{} }

// JSONCodec maps any encoding/json-mapped type — structs round-trip
// field-for-field.
func JSONCodec[T any]() Codec[T] { return jsonCodec[T]{} }

// FuncCodec builds a codec from caller-supplied functions — protobuf,
// msgpack, application framing:
//
//	proto := whitewater.FuncCodec(
//	    func(u *User) ([]byte, error) { return proto.Marshal(u) },
//	    func(b []byte) (*User, error) {
//	        var u User
//	        return &u, proto.Unmarshal(b, &u)
//	    })
func FuncCodec[T any](
	encode func(T) ([]byte, error),
	decode func([]byte) (T, error),
) Codec[T] {
	return funcCodec[T]{encode: encode, decode: decode}
}

// CodecFor picks a codec by type: string is UTF-8, []byte is raw
// identity, everything else is JSON-mapped — so FeedForDomain[Order] just
// works without spelling JSONCodec[Order]().
// SimpleKey restricts StateStore primary keys at compile time to simple
// scalar types (no structs, maps, or JSON-serialized objects).
// Feed keys remain unrestricted (any type + Codec).
type SimpleKey interface {
	~string | ~[]byte | ~int | ~int64 | ~int32 | ~uint | ~uint64 | ~uint32 | ~bool
}

type simpleKeyCodecMarker interface{ isSimpleKeyCodec() }

func (stringCodec) isSimpleKeyCodec() {}
func (bytesCodec) isSimpleKeyCodec()  {}

type int64Codec struct{}

func (int64Codec) isSimpleKeyCodec() {}
func (int64Codec) Encode(v int64) ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b, nil
}
func (int64Codec) Decode(d []byte) (int64, error) {
	if len(d) != 8 {
		return 0, fmt.Errorf("int64 key must be 8 bytes, got %d", len(d))
	}
	return int64(binary.BigEndian.Uint64(d)), nil
}

type int32Codec struct{}

func (int32Codec) isSimpleKeyCodec() {}
func (int32Codec) Encode(v int32) ([]byte, error) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(v))
	return b, nil
}
func (int32Codec) Decode(d []byte) (int32, error) {
	if len(d) != 4 {
		return 0, fmt.Errorf("int32 key must be 4 bytes, got %d", len(d))
	}
	return int32(binary.BigEndian.Uint32(d)), nil
}

type uint64Codec struct{}

func (uint64Codec) isSimpleKeyCodec() {}
func (uint64Codec) Encode(v uint64) ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b, nil
}
func (uint64Codec) Decode(d []byte) (uint64, error) {
	if len(d) != 8 {
		return 0, fmt.Errorf("uint64 key must be 8 bytes, got %d", len(d))
	}
	return binary.BigEndian.Uint64(d), nil
}

type uint32Codec struct{}

func (uint32Codec) isSimpleKeyCodec() {}
func (uint32Codec) Encode(v uint32) ([]byte, error) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b, nil
}
func (uint32Codec) Decode(d []byte) (uint32, error) {
	if len(d) != 4 {
		return 0, fmt.Errorf("uint32 key must be 4 bytes, got %d", len(d))
	}
	return binary.BigEndian.Uint32(d), nil
}

type intCodec struct{}

func (intCodec) isSimpleKeyCodec()            {}
func (intCodec) Encode(v int) ([]byte, error) { return int64Codec{}.Encode(int64(v)) }
func (intCodec) Decode(d []byte) (int, error) { v, err := int64Codec{}.Decode(d); return int(v), err }

type uintCodec struct{}

func (uintCodec) isSimpleKeyCodec()             {}
func (uintCodec) Encode(v uint) ([]byte, error) { return uint64Codec{}.Encode(uint64(v)) }
func (uintCodec) Decode(d []byte) (uint, error) {
	v, err := uint64Codec{}.Decode(d)
	return uint(v), err
}

type boolCodec struct{}

func (boolCodec) isSimpleKeyCodec() {}
func (boolCodec) Encode(v bool) ([]byte, error) {
	if v {
		return []byte{1}, nil
	}
	return []byte{0}, nil
}
func (boolCodec) Decode(d []byte) (bool, error) {
	if len(d) != 1 || (d[0] != 0 && d[0] != 1) {
		return false, fmt.Errorf("bool key must be 1 byte (0/1)")
	}
	return d[0] == 1, nil
}

func Int64Codec() Codec[int64]   { return int64Codec{} }
func Int32Codec() Codec[int32]   { return int32Codec{} }
func Uint64Codec() Codec[uint64] { return uint64Codec{} }
func Uint32Codec() Codec[uint32] { return uint32Codec{} }
func IntCodec() Codec[int]       { return intCodec{} }
func UintCodec() Codec[uint]     { return uintCodec{} }
func BoolCodec() Codec[bool]     { return boolCodec{} }

func requireSimpleKeyCodec[K SimpleKey](c Codec[K]) error {
	if _, ok := any(c).(simpleKeyCodecMarker); ok {
		return nil
	}
	return fmt.Errorf("StateStore primary keys require a simple-key Codec (StringCodec, BytesCodec, Int64Codec, Int32Codec, Uint64Codec, Uint32Codec, IntCodec, UintCodec, or BoolCodec); class/object codecs are supported on Feed keys, not StateStore keys")
}

func CodecFor[T any]() Codec[T] {
	var zero T
	switch any(zero).(type) {
	case string:
		return any(StringCodec()).(Codec[T])
	case []byte:
		return any(BytesCodec()).(Codec[T])
	case int64:
		return any(Int64Codec()).(Codec[T])
	case int32:
		return any(Int32Codec()).(Codec[T])
	case uint64:
		return any(Uint64Codec()).(Codec[T])
	case uint32:
		return any(Uint32Codec()).(Codec[T])
	case int:
		return any(IntCodec()).(Codec[T])
	case uint:
		return any(UintCodec()).(Codec[T])
	case bool:
		return any(BoolCodec()).(Codec[T])
	default:
		return JSONCodec[T]()
	}
}

// Ptr returns a pointer to v — for optional fields like FeedEvent.Key:
// FeedEvent[string, Order]{Key: whitewater.Ptr("order-1"), Value: o}.
func Ptr[T any](v T) *T { return &v }

func encodeOrNil[T any](codec Codec[T], value *T) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	return codec.Encode(*value)
}

func decodeOrNil[T any](codec Codec[T], data []byte) (*T, error) {
	if data == nil {
		return nil, nil
	}
	value, err := codec.Decode(data)
	if err != nil {
		return nil, fmt.Errorf("decode through codec: %w", err)
	}
	return &value, nil
}
