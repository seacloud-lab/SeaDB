package fdb

import (
	"errors"
	"fmt"
	"testing"

	"github.com/seafileltd/sea-db/storage/kv/driver"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

func TestWrapCommitError(t *testing.T) {
	d := &Driver{}
	tests := []struct {
		name         string
		cause        error
		wantTooLarge bool
		wantConflict bool
	}{
		{
			name:         "transaction too large",
			cause:        fdb.Error{Code: 2101},
			wantTooLarge: true,
		},
		{
			name:         "conflict",
			cause:        fdb.Error{Code: 1020},
			wantConflict: true,
		},
		{
			name:  "unrelated error",
			cause: errors.New("commit failed"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fmt.Errorf("failed to write rows: %w", wrapCommitError(tt.cause))
			if got := errors.Is(err, driver.ErrTxnTooLarge); got != tt.wantTooLarge {
				t.Errorf("errors.Is(err, ErrTxnTooLarge) = %v, want %v", got, tt.wantTooLarge)
			}
			if got := d.IsTxConflict(err); got != tt.wantConflict {
				t.Errorf("IsTxConflict(err) = %v, want %v", got, tt.wantConflict)
			}
			if !errors.Is(err, tt.cause) {
				t.Errorf("commit error %v does not wrap original cause %v", err, tt.cause)
			}
			if want, ok := tt.cause.(fdb.Error); ok {
				var got fdb.Error
				if !errors.As(err, &got) || got.Code != want.Code {
					t.Errorf("commit error %v does not wrap FDB error code %d", err, want.Code)
				}
			}
		})
	}
}

func TestIsTxTimeout(t *testing.T) {
	d := &Driver{}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "wrapped transaction_timed_out",
			err:  fmt.Errorf("failed to commit fdb tx: %w", fdb.Error{Code: 1031}),
			want: true,
		},
		{
			name: "wrapped transaction_too_old",
			err:  fmt.Errorf("failed to get fdb key: %w", fdb.Error{Code: 1007}),
			want: true,
		},
		{
			name: "conflict",
			err:  fmt.Errorf("failed to commit fdb tx: %w", fdb.Error{Code: 1020}),
		},
		{
			name: "transaction too large",
			err:  fmt.Errorf("failed to commit fdb tx: %w", fdb.Error{Code: 2101}),
		},
		{
			name: "unrelated error",
			err:  errors.New("commit failed"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := d.IsTxTimeout(tt.err); got != tt.want {
				t.Errorf("IsTxTimeout(err) = %v, want %v", got, tt.want)
			}
		})
	}
}
