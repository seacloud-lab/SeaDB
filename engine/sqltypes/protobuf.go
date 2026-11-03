package sqltypes

import (
	"fmt"
	"math"

	"github.com/DataDog/zstd"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	schemapb "github.com/seafileltd/sea-db/engine/sqltypes/schema"
)

// UnmarshalAllPbFields unmarshals values of all referenced columns
// from protobuf-encoded data using a selective decoding strategy.
//
// Protobuf fields are not guaranteed to be encoded in tag order.
// Therefore, decoding must be performed by sequentially scanning
// the wire data rather than relying on field ordering.
//
// It performs a sequential scan over the protobuf wire format and
// skips fields not present in fieldNames without decoding them. The returned
// values slice always preserves the same order as fieldNames.
func UnmarshalAllPbFields(data []byte, desc protoreflect.MessageDescriptor, fieldNames []protoreflect.Name) ([]any, error) {
	values := make([]any, len(fieldNames))
	if len(data) == 0 || len(fieldNames) == 0 {
		return values, nil
	}

	positionByFieldNumber := make(map[protowire.Number]int, len(fieldNames))
	remaining := 0
	for i, fieldName := range fieldNames {
		fd := desc.Fields().ByName(fieldName)
		if fd == nil {
			continue
		}
		positionByFieldNumber[fd.Number()] = i
		remaining++
	}
	if remaining == 0 {
		return values, nil
	}

	for len(data) > 0 {
		tag, tp, n := protowire.ConsumeTag(data)
		if n < 0 {
			return values, fmt.Errorf("failed to consume tag")
		} else if tag > protowire.MaxValidNumber {
			return values, fmt.Errorf("invalid tag number")
		}

		fd := desc.Fields().ByNumber(tag)
		if fd == nil {
			// Skip mismatch Descriptor
			data = data[n:]
			n = protowire.ConsumeFieldValue(tag, tp, data)
			if n <= 0 {
				return values, fmt.Errorf("failed to consume field value")
			}
			data = data[n:]
			continue
		}

		pos, ok := positionByFieldNumber[tag]
		if !ok {
			// Skip unneeded field
			data = data[n:]
			n = protowire.ConsumeFieldValue(tag, tp, data)
			if n <= 0 {
				return values, fmt.Errorf("failed to consume field value")
			}
			data = data[n:]
			continue
		}

		var v any
		switch {
		case fd.IsMap():
			// The map type is not in use. skip.
			data = data[n:]
			n = protowire.ConsumeFieldValue(tag, tp, data)
			if n <= 0 {
				return values, fmt.Errorf("failed to consume field value")
			}
			data = data[n:]
			continue
		case fd.IsList():
			v, n = unmarshalList(data, fd)
		default:
			v, n = unmarshalScalar(data, fd)
		}
		if n <= 0 {
			return values, fmt.Errorf("failed to unmarshal value")
		}
		data = data[n:]

		values[pos] = v
		remaining--
		// Exit once all target fields are decoded
		if remaining == 0 {
			return values, nil
		}
	}

	return values, nil
}

// UnmarshalPbField unmarshals the value of a column from the given protobuf data.
// It returns nil if the field is not found or if there is an error during
// unmarshaling.
func UnmarshalPbField(data []byte, desc protoreflect.MessageDescriptor, name protoreflect.Name) any {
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

		v, err := unmarshalMessage(chunk, msg)
		if err != nil {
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

		v, err := unmarshalMessage(chunk, msg)
		if err != nil {
			return nil, -1
		}
		return v, offset
	default:
		return nil, -1
	}
}

func unmarshalMessage(chunk []byte, msg protoreflect.MessageDescriptor) (any, error) {
	if len(chunk) == 0 {
		return nil, nil
	}

	switch msg.FullName() {
	case "schema.Compressed":
		value := &schemapb.Compressed{}
		err := proto.Unmarshal(chunk, value)
		if err != nil {
			return nil, err
		}
		_, v, err := decodeCompressed(value)
		if err != nil {
			return nil, err
		}
		return v, nil
	case "google.protobuf.Timestamp":
		value := &timestamppb.Timestamp{}
		err := proto.Unmarshal(chunk, value)
		if err != nil {
			return nil, err
		}

		return value.AsTime().Local(), nil
	case "schema.Value":
		value := &schemapb.Value{}
		err := proto.Unmarshal(chunk, value)
		if err != nil {
			return nil, err
		}
		_, v, err := DecodePbValue(value)
		if err != nil {
			return nil, err
		}
		return v, nil
	case "schema.ListValue":
		value := &schemapb.ListValue{}
		err := proto.Unmarshal(chunk, value)
		if err != nil {
			return nil, err
		}
		_, v, err := decodeListValue(value)
		if err != nil {
			return nil, err
		}
		return v, nil
	case "schema.ChunkOrValue":
		value := &schemapb.ChunkOrValue{}
		err := proto.Unmarshal(chunk, value)
		if err != nil {
			return nil, err
		}
		return decodeChunkOrValue(value)
	}

	return nil, fmt.Errorf("unsupported message")
}

func decodeCompressed(value *schemapb.Compressed) (Kind, any, error) {
	if value == nil {
		return KindError, nil, fmt.Errorf("invalud compressed value")
	}

	data, err := zstd.Decompress(nil, value.Text)
	if err != nil {
		return KindError, nil, err
	}
	return KindString, string(data), nil
}

func decodeListValue(value *schemapb.ListValue) (Kind, any, error) {
	if value == nil {
		return KindSlice, nil, nil
	}

	if len(value.Values) == 0 {
		// Preserve an explicitly stored empty array. SQL IsNull still treats it
		// as empty, while link-formula count distinguishes it from a NULL cell.
		return KindSlice, NewSQLSlice(KindDefault), nil
	}

	kind := KindDefault
	elements := make([]any, len(value.Values))
	for i, e := range value.Values {
		k, v, err := DecodePbValue(e)
		if err != nil {
			return KindError, nil, err
		}
		if i == 0 {
			kind = k
		}
		elements[i] = v
	}
	slice := NewSQLSlice(kind)
	slice.Elements = elements
	return KindSlice, slice, nil
}

func decodeChunkOrValue(value *schemapb.ChunkOrValue) (any, error) {
	if value == nil {
		return nil, nil
	}

	switch x := value.Data.(type) {
	case *schemapb.ChunkOrValue_InlineChunk:
		// Return true as a placeholder. When this column is only accessed by IsNullEpxr, the expr will get this placeholder.
		// If the column is accessed by other epxr's, its value will be retrieved from KVRow.ChunkValue.
		return true, nil
	case *schemapb.ChunkOrValue_InlineValue:
		_, v, err := DecodePbValue(x.InlineValue)
		if err != nil {
			return nil, err
		}
		return v, nil
	}

	return nil, nil
}

func DecodePbValue(v *schemapb.Value) (Kind, any, error) {
	if v == nil {
		return KindError, nil, fmt.Errorf("invalid value")
	}

	switch x := v.Kind.(type) {
	case *schemapb.Value_StringValue:
		return KindString, x.StringValue, nil
	case *schemapb.Value_IntValue:
		return KindInt, x.IntValue, nil
	case *schemapb.Value_FloatValue:
		return KindFloat32, x.FloatValue, nil
	case *schemapb.Value_DoubleValue:
		return KindFloat64, x.DoubleValue, nil
	case *schemapb.Value_BoolValue:
		return KindBool, x.BoolValue, nil
	case *schemapb.Value_TimeValue:
		if x.TimeValue == nil {
			return KindError, nil, fmt.Errorf("invalid time value")
		}
		return KindTime, x.TimeValue.AsTime().Local(), nil
	case *schemapb.Value_Compressed:
		return decodeCompressed(x.Compressed)
	case *schemapb.Value_ListValue:
		return decodeListValue(x.ListValue)
	}

	return KindError, nil, fmt.Errorf("unknown value kind %v", v.Kind)
}
