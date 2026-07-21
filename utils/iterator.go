package utils

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync/atomic"

	"github.com/dgraph-io/ristretto/z"
)

// Iter wraps iter.Seq with error reporting.
// In most cases, use NewIter to build an Iter instead of implementing it
// yourself.
//
// Iter becomes especially useful when composing multiple iterator layers.
// For example, you can call another Iter in the Range() method. (see Batch())

type Iter[V any] interface {
	Range() iter.Seq[V]
	// Error returns the reason iteration stopped early, if any.
	// Always check Error() after iteration completes.
	Error() error
}

type Iter2[K, V any] interface {
	Range() iter.Seq2[K, V]
	// Error returns the reason iteration stopped early, if any.
	// Always check Error() after iteration completes.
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

func Chain[K, V any](it Iter[K], pipe Pipe[K, V]) Iter[V] {
	return NewIter(func(yield func(V) bool) error {
		for v := range pipe.Range(it.Range()) {
			if !yield(v) {
				break
			}
		}
		if pipe.Error() != nil {
			return pipe.Error()
		}
		return it.Error()
	})
}

func Interrupt[V any](it Iter[V], ctx context.Context) Iter[V] {
	return NewIter(func(yield func(V) bool) error {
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

// Pipe is similar to Iter, but it takes an input Seq[K].
// Note: almost all cases, you should use Iter instead of Pipe. Pipe is only
// useful in some advanced cases, such as Parallel() and StableParallel().

type Pipe[K, V any] interface {
	// The input Seq[K] may be consumed only partly, or not consumed at all.
	// Callers must not assume full consumption.
	// Do not iterate the same input Seq[K] more than once.
	Range(iter.Seq[K]) iter.Seq[V]
	// Error returns the reason iteration stopped early, if any.
	// Always check Error() after iteration completes.
	Error() error
}

type ConcurrentPipe[K, V any] interface {
	Pipe[K, V]
	// Fork returns a new pipe instance that shares the same processing logic
	// but maintains independent state, so it can be used safely in parallel.
	Fork() Pipe[K, V]
}

type pipeline[K, V any] struct {
	seq func(iter.Seq[K], func(V) bool) error
	err error
}

func NewPipe[K, V any](seq func(it iter.Seq[K], yield func(V) bool) error) ConcurrentPipe[K, V] {
	return &pipeline[K, V]{seq: seq}
}

func (pipe *pipeline[K, V]) Range(it iter.Seq[K]) iter.Seq[V] {
	return func(yield func(V) bool) {
		pipe.err = pipe.seq(it, yield)
	}
}

func (pipe *pipeline[K, V]) Error() error {
	return pipe.err
}

func (pipe *pipeline[K, V]) Fork() Pipe[K, V] {
	return &pipeline[K, V]{seq: pipe.seq}
}

// Parallel runs the given ConcurrentPipe in parallel with the specified number
// of goroutines.
func Parallel[K, V any](root ConcurrentPipe[K, V], size int) Pipe[K, V] {
	return &parallelPipe[K, V]{root: root, size: size}
}

type parallelPipe[K, V any] struct {
	root ConcurrentPipe[K, V]
	size int

	input   chan K
	output  chan V
	errors  chan error
	closer  *z.Closer
	running atomic.Int32
	err     error
}

func (p *parallelPipe[K, V]) Range(it iter.Seq[K]) iter.Seq[V] {
	return func(yield func(V) bool) {
		if p.size < 1 {
			p.err = fmt.Errorf("parallel number must be at least 1")
			return
		}

		p.input = make(chan K, p.size)
		p.output = make(chan V, p.size)
		p.errors = make(chan error, p.size)
		p.closer = z.NewCloser(p.size + 1)
		p.running.Store(int32(p.size))
		p.err = nil

		for range p.size {
			pipe := p.root.Fork()
			go p.runPipe(pipe)
		}
		go p.runInput(it)

	loop:
		for {
			select {
			case v, ok := <-p.output:
				if !ok {
					break loop
				}
				if !yield(v) {
					break loop
				}
			case <-p.closer.HasBeenClosed():
				break loop
			}
		}
		p.closer.SignalAndWait()

		var errs []error
		for err := range p.errors {
			errs = append(errs, err)
		}
		p.err = errors.Join(errs...)
	}
}

func (p *parallelPipe[K, V]) runInput(it iter.Seq[K]) {
	if it != nil {
	loop:
		for k := range it {
			select {
			case p.input <- k:
			case <-p.closer.HasBeenClosed():
				break loop
			}
		}
	}
	close(p.input)
	p.closer.Done()
}

func (p *parallelPipe[K, V]) pipeInput() iter.Seq[K] {
	return func(yield func(K) bool) {
		for {
			select {
			case k, ok := <-p.input:
				if !ok {
					return
				}
				if !yield(k) {
					return
				}
			case <-p.closer.HasBeenClosed():
				return
			}
		}
	}
}

func (p *parallelPipe[K, V]) runPipe(pipe Pipe[K, V]) {
	it := p.pipeInput()
loop:
	for v := range pipe.Range(it) {
		select {
		case p.output <- v:
		case <-p.closer.HasBeenClosed():
			break loop
		}
	}
	if pipe.Error() != nil {
		p.errors <- pipe.Error()
		p.closer.Signal()
	}
	if p.running.Add(-1) == 0 {
		close(p.output)
		close(p.errors)
	}
	p.closer.Done()
}

func (p *parallelPipe[K, V]) Error() error {
	return p.err
}

// StableParallel is similar to Parallel, but it guarantees that the output
// order is the same as the input order.
// Each forked pipe must process inputs sequentially. For one input, it must
// emit all outputs before reading the next input from the iterator; reading
// ahead can break StableParallel's ordering guarantee.
func StableParallel[K, V any](root ConcurrentPipe[K, V], size int) Pipe[K, V] {
	return &stableParallelPipe[K, V]{root: root, size: size}
}

type stableParallelPipe[K, V any] struct {
	root ConcurrentPipe[K, V]
	size int

	inputs  []chan K
	outputs []chan stableOutput[V]
	errors  chan error
	closer  *z.Closer
	running atomic.Int32
	err     error
}

type stableOutput[V any] struct {
	value V
	end   bool
}

func (p *stableParallelPipe[K, V]) Range(it iter.Seq[K]) iter.Seq[V] {
	return func(yield func(V) bool) {
		if p.size < 1 {
			p.err = fmt.Errorf("parallel number must be at least 1")
			return
		}

		p.inputs = make([]chan K, p.size)
		p.outputs = make([]chan stableOutput[V], p.size)
		for i := range p.size {
			p.inputs[i] = make(chan K, 1)
			p.outputs[i] = make(chan stableOutput[V], 1)
		}
		p.errors = make(chan error, p.size)
		p.closer = z.NewCloser(p.size + 1)
		p.running.Store(int32(p.size))
		p.err = nil

		for i := range p.size {
			pipe := p.root.Fork()
			go p.runPipe(i, pipe)
		}
		go p.runInput(it)

		var i int
		output := p.outputs[i%p.size]
	loop:
		for {
			select {
			case v, ok := <-output:
				if !ok {
					break loop
				}
				if v.end {
					// The pipe has emitted all outputs for the current input,
					// so we can move on to the next input.
					i++
					output = p.outputs[i%p.size]
					continue
				}
				if !yield(v.value) {
					break loop
				}
			case <-p.closer.HasBeenClosed():
				break loop
			}
		}
		p.closer.SignalAndWait()

		var errs []error
		for err := range p.errors {
			errs = append(errs, err)
		}
		p.err = errors.Join(errs...)
	}
}

func (p *stableParallelPipe[K, V]) runInput(it iter.Seq[K]) {
	if it != nil {
		var i int
	loop:
		for k := range it {
			input := p.inputs[i%p.size]
			select {
			case input <- k:
			case <-p.closer.HasBeenClosed():
				break loop
			}
			i++
		}
	}
	for _, input := range p.inputs {
		close(input)
	}
	p.closer.Done()
}

func (p *stableParallelPipe[K, V]) pipeInput(input chan K, output chan stableOutput[V]) iter.Seq[K] {
	return func(yield func(K) bool) {
		for {
			select {
			case k, ok := <-input:
				if !ok {
					return
				}
				if !yield(k) {
					return
				}
			case <-p.closer.HasBeenClosed():
				return
			}
			select {
			case output <- stableOutput[V]{end: true}:
			case <-p.closer.HasBeenClosed():
				return
			}
		}
	}
}

func (p *stableParallelPipe[K, V]) runPipe(i int, pipe Pipe[K, V]) {
	input := p.inputs[i%p.size]
	output := p.outputs[i%p.size]
	it := p.pipeInput(input, output)
loop:
	for v := range pipe.Range(it) {
		select {
		case output <- stableOutput[V]{value: v}:
		case <-p.closer.HasBeenClosed():
			break loop
		}
	}
	if pipe.Error() != nil {
		p.errors <- pipe.Error()
		p.closer.Signal()
	}
	close(output)
	if p.running.Add(-1) == 0 {
		close(p.errors)
	}
	p.closer.Done()
}

func (p *stableParallelPipe[K, V]) Error() error {
	return p.err
}
