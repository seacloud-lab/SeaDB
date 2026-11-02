package utils

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCacheInvalidationDuringLoad(t *testing.T) {
	cache := NewCache[string](time.Minute)
	started, resume := make(chan struct{}), make(chan struct{})
	result := make(chan string, 1)
	go func() {
		calls := 0
		value, _ := cache.Load(context.Background(), "orders", func() (string, error) {
			calls++
			if calls == 1 {
				close(started)
				<-resume
				return "old-id", nil
			}
			return "new-id", nil
		})
		result <- value
	}()
	<-started
	cache.Clear()
	close(resume)
	if value := <-result; value != "new-id" {
		t.Fatalf("in-flight load returned stale value %q", value)
	}
	value, err := cache.Load(context.Background(), "orders", func() (string, error) {
		t.Fatal("invalidated load did not cache the new value")
		return "", nil
	})
	if err != nil || value != "new-id" {
		t.Fatalf("cached value = %q, error = %v", value, err)
	}
}

func TestCacheExpirationAndErrors(t *testing.T) {
	cache := NewCache[string](time.Minute)
	calls := 0
	load := func() (string, error) { calls++; return "id", nil }
	cache.Load(context.Background(), "name", load)
	cache.Load(context.Background(), "name", load)
	if calls != 1 {
		t.Fatalf("cache hit called loader: %d calls", calls)
	}
	cache.Lock()
	entry := cache.entries["name"]
	entry.expires = time.Now().Add(-time.Second)
	cache.entries["name"] = entry
	cache.Unlock()
	cache.Load(context.Background(), "name", load)
	if calls != 2 {
		t.Fatal("expired entry was not reloaded")
	}
	for range 2 {
		_, err := cache.Load(context.Background(), "missing", func() (string, error) {
			calls++
			return "", errors.New("not found")
		})
		if err == nil {
			t.Fatal("expected loader error")
		}
	}
	if calls != 4 {
		t.Fatal("errors must not be cached")
	}
}

func TestCacheGenericValue(t *testing.T) {
	type metadata struct {
		ID      int
		Columns []string
	}
	cache := NewCache[metadata](time.Minute)
	value, err := cache.Load(context.Background(), "table", func() (metadata, error) {
		return metadata{ID: 42, Columns: []string{"name"}}, nil
	})
	if err != nil || value.ID != 42 || len(value.Columns) != 1 {
		t.Fatalf("unexpected cached struct: %+v, error: %v", value, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	value, err = cache.Load(ctx, "table", func() (metadata, error) {
		t.Fatal("loader called with canceled context")
		return metadata{}, nil
	})
	if !errors.Is(err, context.Canceled) || value.ID != 0 || value.Columns != nil {
		t.Fatalf("expected zero value and cancellation, got %+v, %v", value, err)
	}
}
