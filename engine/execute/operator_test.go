package execute

import (
	"testing"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

func TestFifoBuffer1(t *testing.T) {
	buf := newFifoBuffer(1 << 20)
	defer buf.Close()

	if err := buf.Push(sqltypes.Row{"foo": "foo"}); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if err := buf.Push(sqltypes.Row{"bar": "bar"}); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if err := buf.Push(sqltypes.Row{"baz": "baz"}); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if err := buf.Rewind(); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if got, _ := buf.Pop(); got == nil || got.Get("foo") != "foo" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("bar") != "bar" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("baz") != "baz" {
		t.Fatal("unexpected row:", got)
	}

	if err := buf.Rewind(); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if got, _ := buf.Pop(); got == nil || got.Get("foo") != "foo" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("bar") != "bar" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("baz") != "baz" {
		t.Fatal("unexpected row:", got)
	}

	if err := buf.Error(); err != nil {
		t.Fatal("unexpected error:", err)
	}
}

func TestFifoBuffer2(t *testing.T) {
	buf := newFifoBuffer(1)
	defer buf.Close()

	if err := buf.Push(sqltypes.Row{"foo": "foo"}); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if err := buf.Push(sqltypes.Row{"bar": "bar"}); err != nil {
		t.Fatal("unexpected error:", err)
	}
	if err := buf.Push(sqltypes.Row{"baz": "baz"}); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if err := buf.Rewind(); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if got, _ := buf.Pop(); got == nil || got.Get("foo") != "foo" {
		t.Fatal("unexpected row:", got, buf.Error())
	}
	if got, _ := buf.Pop(); got == nil || got.Get("bar") != "bar" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("baz") != "baz" {
		t.Fatal("unexpected row:", got)
	}

	if err := buf.Rewind(); err != nil {
		t.Fatal("unexpected error:", err)
	}

	if got, _ := buf.Pop(); got == nil || got.Get("foo") != "foo" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("bar") != "bar" {
		t.Fatal("unexpected row:", got)
	}
	if got, _ := buf.Pop(); got == nil || got.Get("baz") != "baz" {
		t.Fatal("unexpected row:", got)
	}

	if err := buf.Error(); err != nil {
		t.Fatal("unexpected error:", err)
	}
}
