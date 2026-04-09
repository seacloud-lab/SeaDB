package sqltypes

import (
	"math"
	"time"

	"github.com/DataDog/zstd"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// UnmarshalValue unmarshals the value of a column from the given protobuf data.
// It returns nil if the field is not found or if there is an error during
// unmarshaling.
func UnmarshalValue(data []byte, desc protoreflect.MessageDescriptor, name protoreflect.Name) any {
	if len(data) == 0 {
		return nil
	}
	fd := desc.Fields().ByName(name)
	if fd == nil {
		return nil
	}
	n := skipFields(data, fd.Number())
	if n < 0 {
		return nil
	}
	var v any
	switch {
	case fd.IsMap():
		// The map type is not in use.
		return nil
	case fd.IsList():
		v, n = unmarshalList(data[n:], fd)
	default:
		v, n = unmarshalScalar(data[n:], fd)
	}
	if n < 0 {
		return nil
	}
	return v
}

func skipFields(data []byte, num protowire.Number) int {
	var offset int
	for len(data) > 0 {
		tag, tp, n := protowire.ConsumeTag(data)
		if n < 0 {
			return -1
		} else if tag > protowire.MaxValidNumber {
			return -1
		}

		if tag == num {
			break
		}
		data = data[n:]
		offset += n

		n = protowire.ConsumeFieldValue(tag, tp, data)
		if n < 0 {
			return -1
		}
		data = data[n:]
		offset += n
	}
	return offset
}

func unmarshalList(data []byte, fd protoreflect.FieldDescriptor) (any, int) {
	if len(data) == 0 {
		return nil, 0
	}

	var slice *SQLSlice
	var offset int

	switch fd.Kind() {
	case protoreflect.DoubleKind, protoreflect.Int64Kind, protoreflect.BoolKind, protoreflect.FloatKind:
		if fd.Kind() == protoreflect.DoubleKind {
			slice = NewSQLSlice(KindFloat64)
		} else if fd.Kind() == protoreflect.Int64Kind {
			slice = NewSQLSlice(KindInt)
		} else if fd.Kind() == protoreflect.BoolKind {
			slice = NewSQLSlice(KindBool)
		} else if fd.Kind() == protoreflect.FloatKind {
			slice = NewSQLSlice(KindFloat32)
		}
		v, n := unmarshalPackedScalar(data, fd)
		if n < 0 {
			return nil, -1
		}
		elements, ok := v.([]any)
		if ok {
			slice.Elements = elements
		}
		return slice, n
	case protoreflect.MessageKind:
		slice = NewSQLSlice(KindTime)
	default:
		slice = NewSQLSlice(KindString)
	}

	for len(data) > 0 {
		v, n := unmarshalScalar(data, fd)
		if n < 0 {
			return nil, -1
		} else if n == 0 {
			break
		}
		data = data[n:]
		offset += n
		slice.Elements = append(slice.Elements, v)
	}
	return slice, offset
}

// Since repeated fields of a primitive type (any scalar type that is not string or bytes) are packed by default,
// when unmarshal list elements, the packed data requires additional decoding.
func unmarshalPackedScalar(data []byte, fd protoreflect.FieldDescriptor) (any, int) {
	if len(data) == 0 {
		return nil, 0
	}

	var offset int
	tag, tp, n := protowire.ConsumeTag(data)
	if n < 0 {
		return nil, -1
	} else if tag > protowire.MaxValidNumber {
		return nil, -1
	}
	data = data[n:]
	offset += n

	if tag != fd.Number() {
		return nil, 0
	}

	if tp != protowire.BytesType {
		return nil, -1
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		b, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		out := make([]any, 0, len(b))
		for len(b) > 0 {
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, protowire.DecodeBool(v))
		}
		return out, offset

	case protoreflect.Int32Kind:
		b, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		out := make([]any, 0, len(b)/2)
		for len(b) > 0 {
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, int32(int64(v)))
		}
		return out, offset

	case protoreflect.Int64Kind:
		b, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		out := make([]any, 0, len(b)/2)
		for len(b) > 0 {
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, int64(v))
		}
		return out, offset

	case protoreflect.DoubleKind:
		b, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		if len(b)%8 != 0 {
			return nil, -1
		}
		offset += n
		out := make([]any, 0, len(b)/8)
		for len(b) > 0 {
			v, n := protowire.ConsumeFixed64(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, math.Float64frombits(v))
		}
		return out, offset

	case protoreflect.FloatKind:
		b, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		if len(b)%4 != 0 {
			return nil, -1
		}
		offset += n
		out := make([]any, 0, len(b)/4)
		for len(b) > 0 {
			v, n := protowire.ConsumeFixed32(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, math.Float32frombits(v))
		}
		return out, offset

	case protoreflect.StringKind:
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return string(v), offset

	case protoreflect.BytesKind:
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return v, offset

	case protoreflect.MessageKind:
		chunk, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n

		msg := fd.Message()

		if msg == nil {
			return nil, -1
		}

		v := unmarshalMessage(chunk, msg)
		if v == nil {
			return nil, -1
		}
		return v, offset
	default:
		return nil, -1
	}
}

func unmarshalScalar(data []byte, fd protoreflect.FieldDescriptor) (any, int) {
	if len(data) == 0 {
		return nil, 0
	}

	var offset int
	tag, tp, n := protowire.ConsumeTag(data)
	if n < 0 {
		return nil, -1
	} else if tag > protowire.MaxValidNumber {
		return nil, -1
	}
	data = data[n:]
	offset += n

	if tag != fd.Number() {
		return nil, 0
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		if tp == protowire.VarintType {
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return protowire.DecodeBool(v), offset
		} else {
			return nil, -1
		}

	case protoreflect.Int32Kind:
		if tp == protowire.VarintType {
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return int32(int64(v)), offset
		} else {
			return nil, -1
		}

	case protoreflect.Int64Kind:
		if tp == protowire.VarintType {
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return int64(v), offset
		} else {
			return nil, -1
		}

	case protoreflect.DoubleKind:
		if tp == protowire.Fixed64Type {
			v, n := protowire.ConsumeFixed64(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return math.Float64frombits(v), offset
		} else {
			return nil, -1
		}

	case protoreflect.FloatKind:
		if tp == protowire.Fixed32Type {
			v, n := protowire.ConsumeFixed32(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return math.Float32frombits(v), offset
		} else {
			return nil, -1
		}

	case protoreflect.StringKind:
		if tp != protowire.BytesType {
			return nil, -1
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return string(v), offset

	case protoreflect.BytesKind:
		if tp != protowire.BytesType {
			return nil, -1
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return v, offset

	case protoreflect.MessageKind:
		if tp != protowire.BytesType {
			return nil, -1
		}
		chunk, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, -1
		}
		offset += n

		msg := fd.Message()

		if msg == nil {
			return nil, -1
		}

		v := unmarshalMessage(chunk, msg)
		if v == nil {
			return nil, -1
		}
		return v, offset
	default:
		return nil, -1
	}
}

func unmarshalMessage(chunk []byte, msg protoreflect.MessageDescriptor) any {
	switch msg.FullName() {
	case "schema.Compressed":
		return decodeCompressed(chunk)
	case "google.protobuf.Timestamp":
		return decodeTimestamp(chunk)
	case "schema.Value":
		_, v := decodeValue(chunk)
		return v
	case "schema.ListValue":
		return decodeListValue(chunk)
	case "schema.ChunkOrValue":
		return decodeChunkOrValue(chunk)
	}

	return nil
}

func decodeValue(chunk []byte) (Kind, any) {
	kind := KindDefault
	if len(chunk) == 0 {
		return kind, nil
	}

	// Value is a oneof, so only one field exists.
	tag, tp, n := protowire.ConsumeTag(chunk)
	if n < 0 {
		return kind, nil
	} else if tag > protowire.MaxValidNumber {
		return kind, nil
	}

	data := chunk[n:]

	switch tag {
	case 1: // string_value
		kind = KindString
		if tp != protowire.BytesType {
			return kind, nil
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return kind, nil
		}
		return kind, string(v)
	case 2: // int_value
		kind = KindInt
		if tp != protowire.VarintType {
			return kind, nil
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return kind, nil
		}
		return kind, int64(v)
	case 3: // float_value
		kind = KindFloat32
		if tp != protowire.Fixed32Type {
			return kind, nil
		}
		v, n := protowire.ConsumeFixed32(data)
		if n < 0 {
			return kind, nil
		}
		return kind, math.Float32frombits(v)
	case 4: // double_value
		kind = KindFloat64
		if tp != protowire.Fixed64Type {
			return kind, nil
		}
		v, n := protowire.ConsumeFixed64(data)
		if n < 0 {
			return kind, nil
		}
		return kind, math.Float64frombits(v)
	case 5: // bool_value
		kind = KindBool
		if tp != protowire.VarintType {
			return kind, nil
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return kind, nil
		}
		return kind, protowire.DecodeBool(v)
	case 6: // time_value
		kind = KindTime
		if tp != protowire.BytesType {
			return kind, nil
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return kind, nil
		}
		return kind, decodeTimestamp(v)
	case 7: // list_value
		kind = KindSlice
		if tp != protowire.BytesType {
			return kind, nil
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return kind, nil
		}
		return kind, decodeListValue(v)
	case 8: // compressed
		kind = KindString
		if tp != protowire.BytesType {
			return kind, nil
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return kind, nil
		}

		return kind, decodeCompressed(v)
	}

	return kind, nil
}

func decodeListValue(chunk []byte) any {
	var elements []any
	kind := KindDefault

	if len(chunk) == 0 {
		return nil
	}

	for len(chunk) > 0 {
		tag, tp, n := protowire.ConsumeTag(chunk)
		if n < 0 {
			return nil
		} else if tag > protowire.MaxValidNumber {
			return nil
		}

		chunk = chunk[n:]

		if tag != 1 || tp != protowire.BytesType {
			return nil
		}

		v, n := protowire.ConsumeBytes(chunk)
		if n < 0 {
			return nil
		}

		chunk = chunk[n:]

		k, element := decodeValue(v)
		if element == nil {
			return nil
		}

		kind = k
		elements = append(elements, element)
	}

	slice := NewSQLSlice(kind)
	slice.Elements = elements
	return slice
}

func decodeTimestamp(chunk []byte) any {
	var sec int64
	var nsec int32

	for len(chunk) > 0 {
		tag, _, n := protowire.ConsumeTag(chunk)
		if n < 0 {
			return nil
		} else if tag > protowire.MaxValidNumber {
			return nil
		}

		chunk = chunk[n:]

		switch tag {
		case 1: // seconds
			v, n := protowire.ConsumeVarint(chunk)
			if n < 0 {
				return nil
			}

			chunk = chunk[n:]
			sec = int64(v)
		case 2: // nanos
			v, n := protowire.ConsumeVarint(chunk)
			if n < 0 {
				return nil
			}

			chunk = chunk[n:]
			nsec = int32(v)
		}
	}

	return time.Unix(sec, int64(nsec)).Local()
}

func decodeCompressed(chunk []byte) any {
	if len(chunk) == 0 {
		return nil
	}

	tag, _, n := protowire.ConsumeTag(chunk)
	if n < 0 {
		return nil
	} else if tag > protowire.MaxValidNumber {
		return nil
	}

	data := chunk[n:]

	v, n := protowire.ConsumeBytes(data)
	if n < 0 {
		return nil
	}

	out, err := zstd.Decompress(nil, v)
	if err != nil {
		return nil
	}

	return string(out)
}

func decodeChunkOrValue(chunk []byte) any {
	if len(chunk) == 0 {
		return nil
	}

	tag, _, n := protowire.ConsumeTag(chunk)
	if n < 0 {
		return nil
	} else if tag > protowire.MaxValidNumber {
		return nil
	}

	data := chunk[n:]

	switch tag {
	case 1: // inline_chunk
		return nil
	case 2: // inline_value
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil
		}
		_, decoded := decodeValue(v)
		return decoded
	}

	return nil
}

type ChunkRefs struct {
	NeedChunkID bool
	IDs         []int64
	ColumnKeys  []string
}

func PbValueToRowValue(fieldDesc protoreflect.FieldDescriptor, value protoreflect.Value, refs *ChunkRefs) (Kind, any) {
	switch fieldDesc.Kind() {
	case protoreflect.StringKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindString)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).String())
			}
			return KindSlice, slice
		}
		return KindString, value.String()
	case protoreflect.DoubleKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindFloat64)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Float())
			}
			return KindSlice, slice
		}
		return KindFloat64, value.Float()
	case protoreflect.FloatKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindFloat32)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, float32(list.Get(i).Float()))
			}
			return KindSlice, slice
		}
		return KindFloat32, float32(value.Float())
	case protoreflect.Int64Kind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindInt)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Int())
			}
			return KindSlice, slice
		}
		return KindInt, value.Int()
	case protoreflect.BoolKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindBool)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Bool())
			}
			return KindSlice, slice
		}
		return KindBool, value.Bool()
	case protoreflect.MessageKind:
		if fieldDesc.IsList() {
			kind := KindDefault
			var elements []any
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				k, element := PbMessageToRowValue(list.Get(i).Message(), refs)
				kind = k
				elements = append(elements, element)
			}
			slice := NewSQLSlice(kind)
			slice.Elements = elements
			return KindSlice, slice
		}
		message := value.Message()
		return PbMessageToRowValue(message, refs)
	}

	return KindDefault, nil
}

func PbMessageToRowValue(message protoreflect.Message, refs *ChunkRefs) (Kind, any) {
	descriptor := message.Descriptor()
	switch descriptor.FullName() {
	case "schema.Compressed":
		v := message.Get(descriptor.Fields().ByName("text")).Bytes()
		out, err := zstd.Decompress(nil, v)
		if err != nil {
			return KindString, nil
		}
		return KindString, string(out)
	case "google.protobuf.Timestamp":
		seconds := message.Get(descriptor.Fields().ByName("seconds")).Int()
		nanos := message.Get(descriptor.Fields().ByName("nanos")).Int()
		return KindTime, time.Unix(seconds, nanos).Local()
	case "schema.Value":
		oneof := descriptor.Oneofs().ByName("kind")
		field := message.WhichOneof(oneof)
		if field == nil {
			return KindDefault, nil
		}
		v := message.Get(field)
		return PbValueToRowValue(field, v, refs)
	case "schema.Chunk":
		chunkId := message.Get(descriptor.Fields().ByName("chunk_id")).Int()
		columnKey := message.Get(descriptor.Fields().ByName("column_key")).String()
		if chunkId <= 0 || columnKey == "" {
			return KindDefault, nil
		}
		if refs != nil && refs.NeedChunkID {
			refs.IDs = append(refs.IDs, chunkId)
			refs.ColumnKeys = append(refs.ColumnKeys, columnKey)
		}
		return KindDefault, nil
	case "schema.ListValue":
		field := descriptor.Fields().ByName("values")
		v := message.Get(field)
		return PbValueToRowValue(field, v, refs)
	case "schema.ChunkOrValue":
		oneof := descriptor.Oneofs().ByName("data")
		field := message.WhichOneof(oneof)
		if field == nil {
			return KindDefault, nil
		}
		switch field.Name() {
		case "inline_chunk":
			v := message.Get(field)
			return PbValueToRowValue(field, v, refs)
		case "inline_value":
			v := message.Get(field)
			return PbValueToRowValue(field, v, refs)
		}
	}

	return KindDefault, nil
}
