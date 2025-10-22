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
	case protoreflect.DoubleKind, protoreflect.Int64Kind, protoreflect.BoolKind:
		if fd.Kind() == protoreflect.DoubleKind {
			slice = NewSQLSlice(KindFloat)
		} else if fd.Kind() == protoreflect.Int64Kind {
			slice = NewSQLSlice(KindInt)
		} else if fd.Kind() == protoreflect.BoolKind {
			slice = NewSQLSlice(KindBool)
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
		var out []any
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
		var out []any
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
		var out []any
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
		var out []any
		for len(b) > 0 {
			v, n := protowire.ConsumeFixed64(b)
			if n < 0 {
				return nil, -1
			}
			b = b[n:]
			out = append(out, math.Float64frombits(v))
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
		} else if tp == protowire.BytesType {
			b, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			var out []any
			for len(b) > 0 {
				v, n := protowire.ConsumeVarint(b)
				if n < 0 {
					return nil, -1
				}
				b = b[n:]
				out = append(out, protowire.DecodeBool(v))
			}
			return out, offset
		} else {
			return nil, -1
		}

	case protoreflect.Int32Kind:
		if tp != protowire.VarintType {
			return nil, -1
		}
		if tp == protowire.VarintType {
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			return int32(int64(v)), offset
		} else if tp == protowire.BytesType {
			b, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			var out []any
			for len(b) > 0 {
				v, n := protowire.ConsumeVarint(b)
				if n < 0 {
					return nil, -1
				}
				b = b[n:]
				out = append(out, int32(int64(v)))
			}
			return out, offset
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
		} else if tp == protowire.BytesType {
			b, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, -1
			}
			offset += n
			var out []any
			for len(b) > 0 {
				v, n := protowire.ConsumeVarint(b)
				if n < 0 {
					return nil, -1
				}
				b = b[n:]
				out = append(out, int64(v))
			}
			return out, offset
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
		} else if tp == protowire.BytesType {
			b, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, -1
			}
			if len(b)%8 != 0 {
				return nil, -1
			}
			offset += n
			var out []any
			for len(b) > 0 {
				v, n := protowire.ConsumeFixed64(b)
				if n < 0 {
					return nil, -1
				}
				b = b[n:]
				out = append(out, math.Float64frombits(v))
			}
			return out, offset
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
		v := UnmarshalValue(chunk, msg, protoreflect.Name("text"))
		b, _ := v.([]byte)
		decompressed, err := zstd.Decompress(nil, b)
		if err != nil {
			return nil
		}
		return string(decompressed)
	case "google.protobuf.Timestamp":
		v := UnmarshalValue(chunk, msg, protoreflect.Name("seconds"))
		sec, _ := v.(int64)
		v = UnmarshalValue(chunk, msg, protoreflect.Name("nanos"))
		nsec, _ := v.(int32)

		return time.Unix(sec, int64(nsec)).Local()
	}

	return nil
}

func PbValueToRowValue(fieldDesc protoreflect.FieldDescriptor, value protoreflect.Value) any {
	switch fieldDesc.Kind() {
	case protoreflect.StringKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindString)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).String())
			}
			return slice
		}
		return value.String()
	case protoreflect.DoubleKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindFloat)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Float())
			}
			return slice
		}
		return value.Float()
	case protoreflect.Int64Kind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindInt)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Int())
			}
			return slice
		}
		return value.Int()
	case protoreflect.BoolKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindBool)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).Bool())
			}
			return slice
		}
		return value.Bool()
	case protoreflect.MessageKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindTime)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				element := pbMessageToRowValue(list.Get(i).Message())
				slice.Elements = append(slice.Elements, element)
			}
			return slice
		}
		message := value.Message()
		return pbMessageToRowValue(message)
	}

	return nil
}

func pbMessageToRowValue(message protoreflect.Message) any {
	descriptor := message.Descriptor()
	switch descriptor.FullName() {
	case "schema.Compressed":
		v := message.Get(descriptor.Fields().ByName("text")).Bytes()
		decompressed, err := zstd.Decompress(nil, v)
		if err != nil {
			return nil
		}
		return string(decompressed)
	case "google.protobuf.Timestamp":
		seconds := message.Get(descriptor.Fields().ByName("seconds")).Int()
		nanos := message.Get(descriptor.Fields().ByName("nanos")).Int()
		return time.Unix(seconds, nanos).Local()
	}

	return nil
}
