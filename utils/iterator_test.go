package utils

import (
	"errors"
	"iter"
	"slices"
	"testing"
	"time"
)

func TestStableParallelOrderPreserved(t *testing.T) {
	p := NewPipe(func(it iter.Seq[int], yield func(int) bool) error {
		for k := range it {
			time.Sleep(time.Duration((8 - (k % 8))) * time.Millisecond)
			if !yield(k) {
				return nil
			}
		}
		return nil
	})

	pipe := StableParallel(p, 4)
	input := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	got := slices.Collect(pipe.Range(slices.Values(input)))

	if !slices.Equal(got, input) {
		t.Fatalf("stable order mismatch: got=%v want=%v", got, input)
	}
	if pipe.Error() != nil {
		t.Fatalf("unexpected error: %v", pipe.Error())
	}
}

func TestStableParallelMultiOutputPerInput(t *testing.T) {
	p := NewPipe(func(it iter.Seq[int], yield func(int) bool) error {
		for k := range it {
			if !yield(k) {
				return nil
			}
			if !yield(k * 10) {
				return nil
			}
		}
		return nil
	})

	pipe := StableParallel(p, 3)
	input := []int{1, 2, 3, 4, 5}
	got := slices.Collect(pipe.Range(slices.Values(input)))

	want := []int{1, 10, 2, 20, 3, 30, 4, 40, 5, 50}
	if !slices.Equal(got, want) {
		t.Fatalf("multi-output stable order mismatch: got=%v want=%v", got, want)
	}
	if pipe.Error() != nil {
		t.Fatalf("unexpected error: %v", pipe.Error())
	}
}

func TestStableParallelEarlyConsumerStop(t *testing.T) {
	p := NewPipe(func(it iter.Seq[int], yield func(int) bool) error {
		for k := range it {
			time.Sleep(1 * time.Millisecond)
			if !yield(k) {
				return nil
			}
		}
		return nil
	})

	pipe := StableParallel(p, 4)
	done := make(chan struct{})

	go func() {
		defer close(done)

		input := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		var count int
		for range pipe.Range(slices.Values(input)) {
			count++
			if count == 3 {
				break
			}
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("stable parallel did not stop promptly after consumer break")
	}

	if pipe.Error() != nil {
		t.Fatalf("unexpected error: %v", pipe.Error())
	}
}

func TestStableParallelWorkerErrorPropagation(t *testing.T) {
	errBad := errors.New("bad input")
	p := NewPipe(func(it iter.Seq[int], yield func(int) bool) error {
		for k := range it {
			if k == 1 {
				return errBad
			}
			if !yield(k) {
				return nil
			}
		}
		return nil
	})

	pipe := StableParallel(p, 2)
	input := []int{1, 2, 3, 4, 5}
	_ = slices.Collect(pipe.Range(slices.Values(input)))

	err := pipe.Error()
	if err == nil {
		t.Fatalf("expected worker error")
	}
	if !errors.Is(err, errBad) {
		t.Fatalf("expected joined error to contain sentinel: got=%v", err)
	}
}
