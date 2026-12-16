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

func TestAfterCommitCallbacksDiscardedOnAbort(t *testing.T) {
	tx := &WTX{}
	unexpected := func() { t.Fatal("callback ran on an aborted transaction") }
	tx.AfterCommit("table", unexpected)
	tx.AfterCommit("table", unexpected)
	tx.AfterCommit("", unexpected)
	if len(tx.afterCommit) != 2 {
		t.Fatalf("registered %d callbacks, want 2", len(tx.afterCommit))
	}

	abortErr := errRowWriteExceedsBudget()
	tx.Abort(abortErr)
	if err := tx.Commit(); err != abortErr {
		t.Fatalf("commit error = %v, want %v", err, abortErr)
	}
	if len(tx.afterCommit) != 0 {
		t.Fatalf("retained %d callbacks after commit failure", len(tx.afterCommit))
	}
}

func TestExplicitTransactionRejectsOversizedWriteWithoutRotation(t *testing.T) {
	const budget = "row write exceeds fdb transaction size budget"
	// txnSize is occupied and PrepareSegment allows a split, so a non-explicit
	// transaction would rotate. Rotation commits the nil FoundationDB transaction.
	tx := &WTX{txnSize: 100}
	tx.DisableSegmentCommit()
	if err := tx.CommitIfNeeded(txnSizeLimit - 100); err != nil || tx.err != nil || tx.txnSize != 100 {
		t.Fatalf("fitting explicit write: error = %v, abort = %v, size = %d", err, tx.err, tx.txnSize)
	}
	budgetErr := tx.CommitIfNeeded(txnSizeLimit)
	if budgetErr == nil || budgetErr.Error() != budget || tx.err != budgetErr || tx.txnSize != 100 {
		t.Fatalf("CommitIfNeeded error = %v, abort = %v, size = %d", budgetErr, tx.err, tx.txnSize)
	}
	rotated, err := tx.PrepareSegment(txnSizeLimit-99, true)
	if rotated || err == nil || err.Error() != budget || tx.err != budgetErr || tx.txnSize != 100 {
		t.Fatalf("PrepareSegment rotated = %v, error = %v, abort = %v, size = %d", rotated, err, tx.err, tx.txnSize)
	}
	if commitErr := tx.Commit(); commitErr != budgetErr || tx.txnSize != 100 {
		t.Fatalf("Commit = %v, abort = %v, size = %d", commitErr, tx.err, tx.txnSize)
	}
}
