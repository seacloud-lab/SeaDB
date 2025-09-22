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

	var offset int
	slice := NewSQLSlice(KindString)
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
		if tp != protowire.VarintType {
			return nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return protowire.DecodeBool(v), offset

	case protoreflect.Int32Kind:
		if tp != protowire.VarintType {
			return nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return int32(int64(v)), offset

	case protoreflect.Int64Kind:
		if tp != protowire.VarintType {
			return nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return int64(v), offset

	case protoreflect.DoubleKind:
		if tp != protowire.Fixed64Type {
			return nil, -1
		}
		v, n := protowire.ConsumeFixed64(data)
		if n < 0 {
			return nil, -1
		}
		offset += n
		return math.Float64frombits(v), offset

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
		decompressed, err := zstd.Decompress(nil, v)
		if err != nil {
			return nil, -1
		}
		return string(decompressed), offset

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
		if msg == nil || msg.FullName() != "google.protobuf.Timestamp" {
			return nil, -1
		}
		v := UnmarshalValue(chunk, msg, protoreflect.Name("seconds"))
		sec, _ := v.(int64)
		v = UnmarshalValue(chunk, msg, protoreflect.Name("nanos"))
		nsec, _ := v.(int32)

		return time.Unix(sec, int64(nsec)).Local(), offset

	default:
		return nil, -1
	}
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
	case protoreflect.BytesKind:
		v := value.Bytes()
		decompressed, err := zstd.Decompress(nil, v)
		if err != nil {
			return nil
		}
		return string(decompressed)
	case protoreflect.DoubleKind:
		return value.Float()
	case protoreflect.Int64Kind:
		return value.Int()
	case protoreflect.BoolKind:
		return value.Bool()
	case protoreflect.MessageKind:
		message := value.Message()
		seconds := message.Get(message.Descriptor().Fields().ByName("seconds")).Int()
		nanos := message.Get(message.Descriptor().Fields().ByName("nanos")).Int()
		return time.Unix(seconds, nanos).Local()
	}

	return nil
}
