package sqltypes

import (
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func TestMarshalKVRow(t *testing.T) {
	row := createKVRow(false)

	chunk, err := MarshalSQLRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}

	val, err := UnmarshalSQLRow(chunk)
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

func TestMarshalDCRow(t *testing.T) {
	row := createDCRow()

	chunk, err := MarshalSQLRow(nil, row)
	if err != nil {
		t.Fatal(err)
	}

	val, err := UnmarshalSQLRow(chunk)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := val.(*KVRow)
	if !ok {
		t.Fatalf("expected KVRow, got %T", val)
	}

	if out.PrimaryKey() != 0 {
		t.Fatalf("expected 0, got %d", out.PrimaryKey())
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

	val, err := UnmarshalSQLRow(chunk)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := val.(*KVRow)
	if !ok {
		t.Fatalf("expected KVRow, got %T", val)
	}

	if out.PrimaryKey() != 0 {
		t.Fatalf("expected 0, got %d", out.PrimaryKey())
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

	val, err := UnmarshalSQLRow(chunk)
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
		t.Fatalf("expected foo, got %v", out.Gets(2, "foo"))
	}
	if out.Gets(2, "bar") != "bar" {
		t.Fatalf("expected bar, got %v", out.Gets(2, "bar"))
	}
	if out.Get("baz") != "baz" {
		t.Fatalf("expected baz, got %v", out.Get("baz"))
	}
}

func createKVRow(forJoin bool) *KVRow {
	raw, err := bson.MarshalWithRegistry(bson.DefaultRegistry, document{"foo": "foo"})
	if err != nil {
		panic(err)
	}
	row := NewKVRow(1, raw, forJoin)
	row.Set("bar", "bar")
	return row
}

func createDCRow() *DCRow {
	row := NewDCRow(Row{"foo": "foo"})
	row.Set("bar", "bar")
	return row
}

func createJointRow() *JointRow {
	row := NewJointRow()
	row.AddChild(0, createKVRow(false))
	row.AddChild(1, createDCRow())
	row.AddChild(2, createKVRow(true))
	row.Set("baz", "baz")
	return row
}
