package sqltypes

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func TestMarshalKVRow(t *testing.T) {
	row := createKVRow(false)

	chunk, err := MarshalSQLRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}

	rowDesc := createDescriptor()
	meta := createRowMeta(rowDesc)
	val, err := UnmarshalSQLRow(map[int]*KVRowMeta{-1: meta}, chunk)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := val.(*KVRow)
	if !ok {
		t.Fatalf("expected KVRow, got %T", val)
	}

	if out.PrimaryKey() != 1 {
		t.Fatalf("expected 1, got %d", out.PrimaryKey())
	}
	if out.Get("foo") != "foo" {
		t.Fatalf("expected foo, got %v", out.Get("foo"))
	}
	if out.Get("bar") != "bar" {
		t.Fatalf("expected bar, got %v", out.Get("bar"))
	}
}

func TestMarshalRow(t *testing.T) {
	row := Row{"foo": "foo"}

	chunk, err := MarshalSQLRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}

	val, err := UnmarshalSQLRow(map[int]*KVRowMeta{-1: nil}, chunk)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := val.(*KVRow)
	if !ok {
		t.Fatalf("expected Row, got %T", val)
	}

	if out.PrimaryKey() != 0 {
		t.Fatalf("expected -1, got %d", out.PrimaryKey())
	}
	if out.Get("foo") != "foo" {
		t.Fatalf("expected foo, got %v", out.Get("foo"))
	}
}

func TestMarshalJointRow(t *testing.T) {
	row := createJointRow()

	chunk, err := MarshalSQLRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}

	rowDesc := createDescriptor()
	meta := createRowMeta(rowDesc)
	val, err := UnmarshalSQLRow(map[int]*KVRowMeta{0: meta, 1: meta}, chunk)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := val.(*JointRow)
	if !ok {
		t.Fatalf("expected JointRow, got %T", val)
	}

	if out.Gets(0, "foo") != "foo" {
		t.Fatalf("expected foo, got %v", out.Gets(0, "foo"))
	}
	if out.Gets(0, "bar") != "bar" {
		t.Fatalf("expected bar, got %v", out.Gets(0, "bar"))
	}
	if out.Gets(1, "foo") != "foo" {
		t.Fatalf("expected foo, got %v", out.Gets(1, "foo"))
	}
	if out.Gets(1, "bar") != "bar" {
		t.Fatalf("expected bar, got %v", out.Gets(1, "bar"))
	}
	if out.Gets(2, "foo") != "foo" {
		t.Fatalf("expected bar, got %v", out.Gets(2, "foo"))
	}
	if out.Gets(2, "bar") != "bar" {
		t.Fatalf("expected bar, got %v", out.Gets(2, "bar"))
	}
	if out.Get("baz") != "baz" {
		t.Fatalf("expected baz, got %v", out.Get("baz"))
	}
}

func createKVRow(forJoin bool) *KVRow {
	rowDesc := createDescriptor()
	rowMessage := dynamicpb.NewMessage(rowDesc)
	rowMessage.Set(rowDesc.Fields().ByName("_foo"), protoreflect.ValueOfString("foo"))

	raw, err := proto.Marshal(rowMessage)
	if err != nil {
		panic(err)
	}

	meta := NewKVRowMeta(rowDesc, []string{"foo"}, map[string]int{"foo": 0}, nil)
	row := NewKVRow(1, raw, meta)
	row.Set("bar", "bar")
	return row
}

func createDescriptor() protoreflect.MessageDescriptor {
	descProto := &descriptorpb.DescriptorProto{
		Name: proto.String("Row"),
		Field: []*descriptorpb.FieldDescriptorProto{
			{
				Name:   proto.String("_foo"),
				Number: proto.Int32(1),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			},
		},
	}
	fileDescProto := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("schema.proto"),
		Package: proto.String("schema"),
		MessageType: []*descriptorpb.DescriptorProto{
			descProto,
		},
		Syntax: proto.String("proto3"),
	}
	fileDesc, err := protodesc.NewFile(fileDescProto, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}

	rowDesc := fileDesc.Messages().ByName("Row")

	return rowDesc
}

func createRowMeta(rowDesc protoreflect.MessageDescriptor) *KVRowMeta {
	meta := new(KVRowMeta)
	meta.Descriptor = rowDesc
	meta.FieldNames = map[string]protoreflect.Name{"foo": "_foo"}
	meta.ReusedColumnIndex = map[string]int{"foo": 0}

	return meta
}

func createRow() SQLRow {
	row := make(Row)
	row.Set("foo", "foo")
	row.Set("bar", "bar")
	return row
}

func createJointRow() *JointRow {
	row := NewJointRow()
	row.AddChild(0, createKVRow(false))
	row.AddChild(1, createKVRow(true))
	row.AddChild(2, createRow())
	row.Set("baz", "baz")
	return row
}
