package fdb

import (
	"testing"
	"time"
)

func TestFixedRTXDoesNotRenewAfterExpiry(t *testing.T) {
	expired := time.Now().Add(-time.Minute)
	// A nil underlying transaction would panic if either call tried to reset it.
	tx := &RTX{fixed: true, expire: expired}
	tx.renew(false)
	tx.renew(true)
	if !tx.expire.Equal(expired) {
		t.Fatalf("fixed transaction expiry changed: %v", tx.expire)
	}
}

func TestPrepareSegmentRejectsOversizedWriteWithoutRotation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		used       int
		size       int
		allowSplit bool
		wantError  bool
	}{
		{name: "fits exactly", used: 100, size: txnSizeLimit - 100, allowSplit: true},
		{name: "empty segment too small", size: txnSizeLimit + 1, allowSplit: true, wantError: true},
		{name: "occupied segment also too small", used: 100, size: txnSizeLimit + 1, allowSplit: true, wantError: true},
		{name: "reprepared row does not fit remaining budget", used: 100, size: txnSizeLimit - 99, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No real transaction: these decisions must not attempt to commit.
			tx := &WTX{txnSize: tc.used}
			rotated, err := tx.PrepareSegment(tc.size, tc.allowSplit)
			if rotated || (err != nil) != tc.wantError || tx.txnSize != tc.used {
				t.Fatalf("rotated = %v, error = %v, used = %d", rotated, err, tx.txnSize)
			}
		})
	}
}
