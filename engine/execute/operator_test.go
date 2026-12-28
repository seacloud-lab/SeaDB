package execute

import (
	"context"
	"errors"
	"testing"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

func TestHashJoinBuildCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	op := NewHashJoinOp(&plan.HashJoinOp{InnerColumnKeys: []string{"n1", "n2"}}, ctx, nil, nil)
	op.SetInput(0, sendMultiValues(nil))
	op.SetInput(1, sendMultiValues([]int{1}))

	it := op.Output()
	for range it.Range() {
		t.Fatal("unexpected row")
	}
	if !errors.Is(it.Error(), context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", it.Error())
	}
}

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
