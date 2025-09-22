package utils

import "iter"

// Iter is a simple iterator wrapper that captures errors.
// Usage:
//
//	it := NewIter(func(yield func(T) bool) error {
//	    for ... {
//	        if !yield(v) {
//	            break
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
type Iter[V any] struct {
	seq iter.Seq[V]
	err error
}

func NewIter[V any](fn func(yield func(V) bool) error) *Iter[V] {
	var it Iter[V]
	it.seq = func(yield func(V) bool) {
		it.err = fn(yield)
	}
	return &it
}

func (it *Iter[V]) Range() iter.Seq[V] {
	return it.seq
}

func (it *Iter[V]) Error() error {
	return it.err
}

// Iter2 is a simple iterator wrapper that captures errors.
type Iter2[K, V any] struct {
	seq iter.Seq2[K, V]
	err error
}

func NewIter2[K, V any](fn func(yield func(K, V) bool) error) *Iter2[K, V] {
	var it Iter2[K, V]
	it.seq = func(yield func(K, V) bool) {
		it.err = fn(yield)
	}
	return &it
}

func (it Iter2[K, V]) Range() iter.Seq2[K, V] {
	return it.seq
}

func (it Iter2[K, V]) Error() error {
	return it.err
}
