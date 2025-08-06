package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/db"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type RowSchema struct {
	NextFieldNumber uint64
	protoreflect.FileDescriptor
	table *Table
}

// NewRowSchema will create an empty RowSchema.
func (table *Table) NewRowSchema() error {
	descProto := &descriptorpb.DescriptorProto{
		Name: proto.String("Row"),
	}

	fileDescProto := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("schema.proto"),
		Package:    proto.String("schema"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			descProto,
		},
		Syntax: proto.String("proto3"),
	}

	desc, err := protodesc.NewFile(fileDescProto, protoregistry.GlobalFiles)
	if err != nil {
		return err
	}

	table.rowSchema = &RowSchema{
		NextFieldNumber: 1,
		FileDescriptor:  desc,
		table:           table,
	}
	return nil
}

func (table *Table) loadRowSchema(tx db.Txn) error {
	rowSchema := new(RowSchema)
	key := new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_next_field_number")
	item, err := tx.Get(key.Bytes())
	if err != nil {
		return fmt.Errorf("failed to get next field number: %w", err)
	}
	value, err := item.ValueCopy(nil)
	if err != nil {
		return fmt.Errorf("failed to copy item: %w", err)
	}
	rowSchema.NextFieldNumber = binary.BigEndian.Uint64(value)

	// Do not use bytes.Buffer.Reset, as it will cause the content of the previous key to change.
	key = new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_descriptor")
	item, err = tx.Get(key.Bytes())
	if err != nil {
		return fmt.Errorf("failed to get file descriptor proto: %w", err)
	}
	value, err = item.ValueCopy(nil)
	if err != nil {
		return fmt.Errorf("failed to copy item: %w", err)
	}

	var fileDescProto descriptorpb.FileDescriptorProto
	err = proto.Unmarshal(value, &fileDescProto)
	if err != nil {
		return fmt.Errorf("failed to decode file descriptor proto: %w", err)
	}

	desc, err := protodesc.NewFile(&fileDescProto, protoregistry.GlobalFiles)
	if err != nil {
		return fmt.Errorf("failed to create file descriptor: %w", err)
	}
	rowSchema.FileDescriptor = desc

	rowSchema.table = table

	table.rowSchema = rowSchema
	return nil
}

func (schema *RowSchema) save() error {
	table := schema.table
	fileDescProto := protodesc.ToFileDescriptorProto(schema)
	data, err := proto.Marshal(fileDescProto)
	if err != nil {
		return err
	}

	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, schema.NextFieldNumber)
	key := new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_next_field_number")
	err = tx.Set(key.Bytes(), buf)
	if err != nil {
		return fmt.Errorf("failed to set next field number: %w", err)
	}

	key = new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_descriptor")
	err = tx.Set(key.Bytes(), data)
	if err != nil {
		return fmt.Errorf("failed to set file descriptor proto: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	return nil
}

func (table *Table) marshalRow(row sqltypes.Row) ([]byte, error) {
	schema := table.rowSchema
	columns := table.Columns
	rowDesc := schema.Messages().ByName("Row")
	rowMessage := dynamicpb.NewMessage(rowDesc)

	for _, column := range columns {
		fieldName := protoreflect.Name("_" + column.Key)
		value := row.Get(column.Key)
		if value == nil {
			continue
		}
		field := rowDesc.Fields().ByName(fieldName)
		if field == nil {
			continue
		}

		pbValue, err := rowValueToPbValue(column.Kind, rowMessage, field, value)
		if err != nil {
			return nil, err
		}
		rowMessage.Set(field, pbValue)
	}

	data, err := proto.Marshal(rowMessage)
	if err != nil {
		return nil, err
	}

	return data, nil
}

func (table *Table) unmarshalRow(data []byte) (sqltypes.Row, error) {
	schema := table.rowSchema
	columns := table.Columns
	rowDesc := schema.Messages().ByName("Row")
	rowMessage := dynamicpb.NewMessage(rowDesc)

	err := proto.Unmarshal(data, rowMessage)
	if err != nil {
		return nil, err
	}

	row := make(sqltypes.Row)

	for _, column := range columns {
		fieldName := protoreflect.Name("_" + column.Key)
		fieldDesc := rowDesc.Fields().ByName(fieldName)
		if fieldDesc == nil {
			row[column.Key] = nil
			continue
		}
		reflectValue := rowMessage.Get(fieldDesc)
		value := sqltypes.PbValueToRowValue(fieldDesc, reflectValue)
		row[column.Key] = value
	}

	return row, nil
}

func rowValueToPbValue(kind sqltypes.Kind, rowMessage *dynamicpb.Message, field protoreflect.FieldDescriptor, value any) (protoreflect.Value, error) {
	var pbValue protoreflect.Value

	switch kind {
	case sqltypes.KindString:
		v, _ := value.(string)
		return protoreflect.ValueOfString(v), nil
	case sqltypes.KindFloat, sqltypes.KindDuration:
		v, _ := value.(float64)
		return protoreflect.ValueOfFloat64(v), nil
	case sqltypes.KindBool:
		v, _ := value.(bool)
		return protoreflect.ValueOfBool(v), nil
	case sqltypes.KindTime:
		v, _ := value.(time.Time)
		t := timestamppb.New(v)
		return protoreflect.ValueOfMessage(t.ProtoReflect()), nil
	case sqltypes.KindSlice:
		list := rowMessage.NewField(field).List()
		slice, ok := value.(*sqltypes.SQLSlice)
		if !ok {
			return protoreflect.ValueOfList(list), nil
		}
		if slice.ElmtKind != sqltypes.KindString {
			return pbValue, fmt.Errorf("elment kind must be string")
		}

		for _, e := range slice.Elements {
			pbe, err := rowValueToPbValue(slice.ElmtKind, rowMessage, field, e)
			if err != nil {
				return pbValue, err
			}
			list.Append(pbe)
		}

		return protoreflect.ValueOfList(list), nil
	}

	return pbValue, fmt.Errorf("unsupproted column kind: %v", kind)
}

func (schema *RowSchema) addColumn(column *sqltypes.Column) error {
	table := schema.table
	fieldLabel, fieldType := getFieldLabelAndType(column.Kind)
	if fieldType == nil {
		return fmt.Errorf("unsupproted column kind: %v", column.Kind)
	}

	var fieldTypeName *string
	if column.Kind == sqltypes.KindTime {
		fieldTypeName = proto.String("google.protobuf.Timestamp")
	}

	fileDescProto := protodesc.ToFileDescriptorProto(schema)
	cloned := proto.Clone(fileDescProto).(*descriptorpb.FileDescriptorProto)

	newField := &descriptorpb.FieldDescriptorProto{
		Name:     proto.String("_" + column.Key),
		Number:   proto.Int32(int32(schema.NextFieldNumber)),
		Label:    fieldLabel.Enum(),
		Type:     fieldType,
		TypeName: fieldTypeName,
	}
	cloned.MessageType[0].Field = append(cloned.MessageType[0].Field, newField)

	if fieldLabel == descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL {
		// By default, in Protocol Buffers, each field has a default value. If a field is set to its default value, it will not be serialized.
		// For example, the default value for a bool field is false, so if the value is false, it will not be written to the output.
		// To enable serialization of default values and distinguish between "explicitly set to the default value" and "not set at all," we need to set Proto3Optional.
		cloned.MessageType[0].OneofDecl = append(cloned.MessageType[0].OneofDecl, &descriptorpb.OneofDescriptorProto{
			Name: proto.String("optional_" + column.Key),
		})
		oneofIndex := len(cloned.MessageType[0].OneofDecl) - 1
		newField.Proto3Optional = proto.Bool(true)
		newField.OneofIndex = proto.Int32(int32(oneofIndex))
	}

	desc, err := protodesc.NewFile(cloned, protoregistry.GlobalFiles)
	if err != nil {
		return err
	}

	data, err := proto.Marshal(cloned)
	if err != nil {
		return err
	}

	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	nextFieldNumber := schema.NextFieldNumber + 1
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, nextFieldNumber)
	key := new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_next_field_number")
	err = tx.Set(key.Bytes(), buf)
	if err != nil {
		return fmt.Errorf("failed to set next field number: %w", err)
	}

	key = new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_descriptor")
	err = tx.Set(key.Bytes(), data)
	if err != nil {
		return fmt.Errorf("failed to set file descriptor proto: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	schema.NextFieldNumber++
	schema.FileDescriptor = desc

	return nil
}

func getFieldLabelAndType(kind sqltypes.Kind) (descriptorpb.FieldDescriptorProto_Label, *descriptorpb.FieldDescriptorProto_Type) {
	switch kind {
	case sqltypes.KindString:
		return descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	case sqltypes.KindFloat, sqltypes.KindDuration:
		return descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE.Enum()
	case sqltypes.KindBool:
		return descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum()
	case sqltypes.KindTime:
		return descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum()
	case sqltypes.KindSlice:
		return descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	}

	return descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, nil
}

func (schema *RowSchema) delColumn(column *sqltypes.Column) error {
	table := schema.table
	fileDescProto := protodesc.ToFileDescriptorProto(schema)
	cloned := proto.Clone(fileDescProto).(*descriptorpb.FileDescriptorProto)

	fields := cloned.MessageType[0].Field

	found := false
	fieldName := "_" + column.Key
	for i, field := range fields {
		if field.GetName() == fieldName {
			found = true
			cloned.MessageType[0].Field = append(cloned.MessageType[0].Field[:i], cloned.MessageType[0].Field[i+1:]...)
			break
		}
	}

	if !found {
		return nil
	}

	oneofIndex := 0
	var oneofDecl []*descriptorpb.OneofDescriptorProto
	for _, field := range cloned.MessageType[0].Field {
		if field.Proto3Optional == nil {
			continue
		}
		fieldName := field.GetName()
		oneofDesc := findOneofDescByName(cloned.MessageType[0].OneofDecl, "optional"+fieldName)
		if oneofDesc == nil {
			oneofDesc = &descriptorpb.OneofDescriptorProto{
				Name: proto.String("optional" + fieldName),
			}
		}
		oneofDecl = append(oneofDecl, oneofDesc)
		field.OneofIndex = proto.Int32(int32(oneofIndex))
		oneofIndex++
	}
	cloned.MessageType[0].OneofDecl = oneofDecl

	desc, err := protodesc.NewFile(cloned, protoregistry.GlobalFiles)
	if err != nil {
		return err
	}

	data, err := proto.Marshal(cloned)
	if err != nil {
		return err
	}

	tx, err := table.Base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	key := new(bytes.Buffer)
	key.WriteByte(rowSchemaFlag)
	key.WriteString(table.Id)
	key.WriteString("schema_descriptor")
	err = tx.Set(key.Bytes(), data)
	if err != nil {
		return fmt.Errorf("failed to set file descriptor proto: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit: %w", err)
	}

	schema.FileDescriptor = desc

	return nil
}

func findOneofDescByName(oneofDecl []*descriptorpb.OneofDescriptorProto, name string) *descriptorpb.OneofDescriptorProto {
	for _, desc := range oneofDecl {
		if desc.GetName() == name {
			return desc
		}
	}
	return nil
}
