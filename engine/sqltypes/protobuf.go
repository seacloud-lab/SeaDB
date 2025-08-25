package sqltypes

import (
	"math"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// UnmarshalValue unmarshals the value of a column from the given protobuf data.
// It returns nil if the field is not found or if there is an error during
// unmarshaling.
func UnmarshalValue(data []byte, desc protoreflect.MessageDescriptor, name protoreflect.Name) any {
	for len(data) > 0 {
		fd, v, n := unmarshalFirstValue(data, desc)
		if n < 0 {
			return nil
		}
		data = data[n:]
		if fd == nil {
			continue
		}
		if fd.Name() == name {
			return v
		}
	}
	return nil
}

func unmarshalFirstValue(data []byte, desc protoreflect.MessageDescriptor) (field protoreflect.FieldDescriptor, value any, offset int) {
	for len(data) > 0 {
		fd, v, n := unmarshalFirstField(data, desc)
		if n < 0 {
			return nil, nil, -1
		}
		data = data[n:]
		offset += n
		if fd != nil {
			field = fd
			value = v
			break
		}
	}
	if field == nil || !field.IsList() {
		return
	}

	// For list types, we need to continue reading until we find a different
	// field.
	slice := NewSQLSlice(KindString)
	slice.Elements = append(slice.Elements, value)
	for len(data) > 0 {
		fd, v, n := unmarshalFirstField(data, desc)
		if n < 0 {
			return nil, nil, -1
		}
		if fd == nil || fd.Name() != field.Name() {
			break
		}
		data = data[n:]
		offset += n
		slice.Elements = append(slice.Elements, v)
	}
	value = slice
	return
}

func unmarshalFirstField(data []byte, desc protoreflect.MessageDescriptor) (protoreflect.FieldDescriptor, any, int) {
	var offset int

	tag, tp, n := protowire.ConsumeTag(data)
	if n < 0 {
		return nil, nil, -1
	} else if tag > protowire.MaxValidNumber {
		return nil, nil, -1
	}
	data = data[n:]
	offset += n

	fd := desc.Fields().ByNumber(tag)
	if fd == nil {
		n := protowire.ConsumeFieldValue(tag, tp, data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return nil, nil, offset
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		if tp != protowire.VarintType {
			return nil, nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return fd, protowire.DecodeBool(v), offset

	case protoreflect.Int32Kind:
		if tp != protowire.VarintType {
			return nil, nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return fd, int32(v), offset

	case protoreflect.Int64Kind:
		if tp != protowire.VarintType {
			return nil, nil, -1
		}
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return fd, int64(v), offset

	case protoreflect.DoubleKind:
		if tp != protowire.Fixed64Type {
			return nil, nil, -1
		}
		v, n := protowire.ConsumeFixed64(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return fd, math.Float64frombits(v), offset

	case protoreflect.StringKind:
		if tp != protowire.BytesType {
			return nil, nil, -1
		}
		v, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n
		return fd, string(v), offset

	case protoreflect.MessageKind:
		if tp != protowire.BytesType {
			return nil, nil, -1
		}
		chunk, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return nil, nil, -1
		}
		offset += n

		var (
			sec  int64
			nsec int64
		)
		for len(chunk) > 0 {
			d, v, n := unmarshalFirstField(chunk, fd.Message())
			if n < 0 {
				return nil, nil, -1
			}
			chunk = chunk[n:]

			if d == nil {
				continue
			}
			switch string(d.Name()) {
			case "seconds":
				if s, ok := v.(int64); ok {
					sec = s
				}
			case "nanos":
				if s, ok := v.(int32); ok {
					nsec = int64(s)
				}
			}
		}
		return fd, time.Unix(sec, nsec).Local(), offset

	default:
		return nil, nil, -1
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
