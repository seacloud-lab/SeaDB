package utils

import (
	"context"
	"iter"
)

// Iter is a simple iterator wrapper that captures errors.
// Usage:
//
//	it := NewIter(func(yield func(T) bool) error {
//	    for ... {
//	        if !yield(v) {
//	            return nil
//	        }
//	    }
//	    return nil
//	})
//
//	for v := range it.Range() {
//	    ...
//	}
//	if it.Error() != nil {
//	    ...
//	}
type Iter[V any] interface {
	Range() iter.Seq[V]
	// Error reports any error that caused the returned sequence to stop
	// iterating. Always call Error() after iteration finishes.
	Error() error
}

type Iter2[K, V any] interface {
	Range() iter.Seq2[K, V]
	// Error reports any error that caused the returned sequence to stop
	// iterating. Always call Error() after iteration finishes.
	Error() error
}

func Batch[V any](it Iter[V], size int) Iter[[]V] {
	return NewIter(func(yield func([]V) bool) error {
		size = max(size, 1)
		items := make([]V, 0, size)
		for item := range it.Range() {
			items = append(items, item)
			if len(items) < size {
				continue
			}
			if !yield(items) {
				return nil
			}
			items = make([]V, 0, size)
		}
		if it.Error() != nil {
			return it.Error()
		}
		if len(items) > 0 {
			yield(items)
		}
		return nil
	})
}

func Interrupt[V any](it Iter[V], ctx context.Context) Iter[V] {
	return NewIter(func(yield func(V) bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		const count int = 1000

		var i int
		for item := range it.Range() {
			if i++; i%count == 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
			}

			if !yield(item) {
				return nil
			}
		}
		return it.Error()
	})
}

type iterator[V any] struct {
	seq func(func(V) bool) error
	err error
}

func NewIter[V any](seq func(yield func(V) bool) error) Iter[V] {
	return &iterator[V]{seq: seq}
}

func (it *iterator[V]) Range() iter.Seq[V] {
	return func(yield func(V) bool) {
		it.err = it.seq(yield)
	}
}

func (it *iterator[V]) Error() error {
	return it.err
}

type iterator2[K, V any] struct {
	seq func(func(K, V) bool) error
	err error
}

func NewIter2[K, V any](seq func(yield func(K, V) bool) error) Iter2[K, V] {
	return &iterator2[K, V]{seq: seq}
}

func (it *iterator2[K, V]) Range() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		it.err = it.seq(yield)
	}
}

func (it *iterator2[K, V]) Error() error {
	return it.err
}
