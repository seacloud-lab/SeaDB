package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"

	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/utils"
)

func TestQueryTimeQuotaWindow(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	quota := newQueryTimeQuota(10*time.Second, func() time.Time { return now })

	quota.record("a", 9*time.Second)
	if got := quota.retryAfter("a"); got != 0 {
		t.Fatalf("below budget: retry after %d, want 0", got)
	}
	quota.record("a", time.Second)
	if got := quota.retryAfter("a"); got != 300 {
		t.Fatalf("at budget: retry after %d, want 300", got)
	}
	if got := quota.retryAfter("b"); got != 0 {
		t.Fatalf("independent base: retry after %d, want 0", got)
	}

	now = start.Add(queryTimeWindow - time.Millisecond)
	if got := quota.retryAfter("a"); got != 1 {
		t.Fatalf("before boundary: retry after %d, want 1", got)
	}
	now = start.Add(queryTimeWindow)
	if got := quota.retryAfter("a"); got != 0 {
		t.Fatalf("next window: retry after %d, want 0", got)
	}

	now = start.Add(4*queryTimeWindow + 3*time.Second)
	quota.record("a", 10*time.Second)
	if got := quota.retryAfter("a"); got != 297 {
		t.Fatalf("after idle windows: retry after %d, want 297", got)
	}
}

func TestQueryTimeQuotaConcurrentRecords(t *testing.T) {
	const queries = 100
	quota := newQueryTimeQuota(queries*time.Millisecond, func() time.Time { return time.Unix(0, 0) })

	var wg sync.WaitGroup
	for range queries {
		wg.Go(func() {
			quota.record("base", time.Millisecond)
		})
	}
	wg.Wait()

	if got := quota.usage["base"]; got != queries*time.Millisecond {
		t.Fatalf("concurrent usage: got %s, want %s", got, queries*time.Millisecond)
	}
}

func TestQueryTimeQuotaQueryFailureRecordedInCompletionWindow(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	advanceOnRead := false
	quota := newQueryTimeQuota(10*time.Second, func() time.Time {
		current := now
		if advanceOnRead {
			advanceOnRead = false
			now = start.Add(queryTimeWindow + 2*time.Second)
		}
		return current
	})

	node, err := parser.Parse("SELECT * FROM missing")
	if err != nil {
		t.Fatal(err)
	}
	quota.record("base", 4*time.Second)
	now = start.Add(queryTimeWindow - 3*time.Second)
	advanceOnRead = true
	_, _, err = quota.runQuery(context.Background(), optimizer.NewBases(), "base", "", &QueryRequest{Node: node}, nil)
	if !errors.Is(err, optimizer.ErrCheckFailure) {
		t.Fatalf("query error: got %v, want %v", err, optimizer.ErrCheckFailure)
	}
	if got := quota.usage["base"]; got != 5*time.Second {
		t.Fatalf("completion window usage: got %s, want 5s", got)
	}
}

func TestQueryTimeQuotaStatementScope(t *testing.T) {
	previous := readQueryQuota
	t.Cleanup(func() { readQueryQuota = previous })
	readQueryQuota = newQueryTimeQuota(time.Second, time.Now)

	for _, tc := range []struct {
		node    ast.Node
		metered bool
	}{
		{&ast.SelectStmt{}, true},
		{&ast.ExplainStmt{}, true},
		{&ast.InsertStmt{}, false},
		{&ast.UpdateStmt{}, false},
		{&ast.DeleteStmt{}, false},
	} {
		if got := quotaForReadQuery(tc.node) != nil; got != tc.metered {
			t.Errorf("%T metered: got %t, want %t", tc.node, got, tc.metered)
		}
	}

	readQueryQuota = nil
	rsp := httptest.NewRecorder()
	if err := quotaForReadQuery(&ast.SelectStmt{}).check(rsp, "base"); err != nil || rsp.Header().Get("Retry-After") != "" {
		t.Fatalf("disabled quota: got error %v and Retry-After %q", err, rsp.Header().Get("Retry-After"))
	}
}

func TestQueryTimeQuotaBaseQueryRejection(t *testing.T) {
	const baseID = "4db756f9-12cb-44d7-abc1-d950ec87c4a9"
	previous := readQueryQuota
	t.Cleanup(func() { readQueryQuota = previous })
	now := time.Unix(0, 0)
	readQueryQuota = newQueryTimeQuota(time.Second, func() time.Time { return now })
	readQueryQuota.record(baseID, time.Second)
	now = now.Add(2 * time.Minute)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/"+baseID+"/query", strings.NewReader(`{"sql":"SELECT * FROM t"}`))
	ctx := context.WithValue(req.Context(), utils.UserInfoKey, &utils.UserInfo{})
	ctx = context.WithValue(ctx, utils.ReqIDKey, &utils.ReqInfo{})
	req = mux.SetURLVars(req.WithContext(ctx), map[string]string{"dtable-uuid": baseID})

	rsp := httptest.NewRecorder()
	appErr := queryBaseCB(rsp, req)
	if appErr == nil || appErr.Code != http.StatusTooManyRequests || appErr.Message != "query time limit exceeded for this base" {
		t.Fatalf("quota rejection: got %#v", appErr)
	}
	if got := rsp.Header().Get("Retry-After"); got != "180" {
		t.Fatalf("Retry-After: got %q, want 180", got)
	}
	if got := readQueryQuota.usage[baseID]; got != time.Second {
		t.Fatalf("rejected request usage: got %s, want 1s", got)
	}
}
