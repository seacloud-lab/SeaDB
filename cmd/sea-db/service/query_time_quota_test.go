package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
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
	quota := newQueryTimeQuota(10*time.Millisecond, func() time.Time { return time.Unix(0, 0) })

	// Admission uses completed query time, so concurrent reads may all be admitted.
	for range queries {
		if got := quota.retryAfter("base"); got != 0 {
			t.Fatalf("unexpected retry after %d before queries complete", got)
		}
	}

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
	if got := quota.retryAfter("base"); got != 300 {
		t.Fatalf("after queries complete: retry after %d, want 300", got)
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

func callQuotaTestQuery(t *testing.T, baseID, sql string) (*httptest.ResponseRecorder, *appError) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"sql": sql})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/"+baseID+"/query", bytes.NewReader(body))
	ctx := context.WithValue(req.Context(), utils.UserInfoKey, &utils.UserInfo{BaseID: baseID})
	ctx = context.WithValue(ctx, utils.ReqIDKey, &utils.ReqInfo{})
	req = req.WithContext(ctx)

	req = mux.SetURLVars(req, map[string]string{"dtable-uuid": baseID})
	rsp := httptest.NewRecorder()
	return rsp, queryBaseCB(rsp, req)
}

func requireQuotaRejection(t *testing.T, rsp *httptest.ResponseRecorder, appErr *appError) {
	t.Helper()
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusTooManyRequests, appErr.Code)
	require.Equal(t, "query time limit exceeded for this base", appErr.Message)
	require.NotEmpty(t, rsp.Header().Get("Retry-After"))
}

func TestQueryTimeQuotaBaseQueryRejection(t *testing.T) {
	const baseID = "4db756f9-12cb-44d7-abc1-d950ec87c4a9"
	previous := readQueryQuota
	t.Cleanup(func() { readQueryQuota = previous })
	now := time.Unix(0, 0)
	readQueryQuota = newQueryTimeQuota(time.Second, func() time.Time { return now })
	readQueryQuota.record(baseID, time.Second)
	now = now.Add(2 * time.Minute)

	rsp, appErr := callQuotaTestQuery(t, baseID, "SELECT * FROM t")
	requireQuotaRejection(t, rsp, appErr)
	require.Equal(t, "180", rsp.Header().Get("Retry-After"))
	require.Equal(t, time.Second, readQueryQuota.usage[baseID])
}

func TestQueryTimeQuotaBaseQueryLifecycle(t *testing.T) {
	previousQuota, previousStorage := readQueryQuota, *option.Storage
	t.Cleanup(func() {
		readQueryQuota = previousQuota
		*option.Storage = previousStorage
	})
	option.Storage.Backend = "pebble"
	option.Storage.DataDir = t.TempDir()
	option.Storage.KeyPrefix = ""
	require.NoError(t, kv.Init())
	t.Cleanup(kv.Shutdown)
	t.Cleanup(basemanager.Shutdown)

	previousSQLConfig := optimizer.SQLConfig
	optimizer.Init(option.GetDefaultSQLOptions())
	t.Cleanup(func() { optimizer.Init(previousSQLConfig) })

	createBase := func(tableName string, score int64) string {
		base, err := basemanager.GetBase(uuid.NewString(), true)
		require.NoError(t, err)
		defer base.Close()
		tableID, err := base.CreateTableWithColumns(tableName, nil, []*sqltypes.Column{{Name: "score", Type: "int64"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(tableID, false, nil)
		require.NoError(t, err)
		_, err = table.Insert(context.Background(), []sqltypes.Row{{table.ColumnsByName["score"].Key: score}}, nil)
		require.NoError(t, err)
		return base.ID
	}
	baseA, baseB := createBase("quota_a", 11), createBase("quota_b", 22)
	now := time.Unix(0, 0)
	quota := newQueryTimeQuota(2*time.Millisecond, func() time.Time {
		current := now
		now = now.Add(time.Millisecond)
		return current
	})
	readQueryQuota = quota

	requireResult := func(rsp *httptest.ResponseRecorder, appErr *appError, expected float64) {
		t.Helper()
		require.Nil(t, appErr)
		var response struct {
			Success bool
			Results []map[string]float64
		}
		require.NoError(t, json.Unmarshal(rsp.Body.Bytes(), &response))
		require.True(t, response.Success)
		require.Len(t, response.Results, 1)
		require.Len(t, response.Results[0], 1)
		for _, value := range response.Results[0] {
			require.Equal(t, expected, value)
		}
	}

	missingID := uuid.NewString()
	_, appErr := callQuotaTestQuery(t, missingID, "SELECT * FROM quota_a")
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusNotFound, appErr.Code)
	require.Empty(t, quota.usage)

	rsp, appErr := callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireResult(rsp, appErr, 11)
	require.Equal(t, time.Millisecond, quota.usage[baseA])

	rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireResult(rsp, appErr, 11)
	require.Equal(t, 2*time.Millisecond, quota.usage[baseA])

	rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireQuotaRejection(t, rsp, appErr)

	// Base B retains its own budget when Base A is exhausted.
	rsp, appErr = callQuotaTestQuery(t, baseB, "SELECT score AS quota_value FROM quota_b")
	requireResult(rsp, appErr, 22)
	require.Equal(t, time.Millisecond, quota.usage[baseB])

	_, appErr = callQuotaTestQuery(t, baseA, "UPDATE quota_a SET score = 12 WHERE score = 11")
	require.Nil(t, appErr)
	require.Equal(t, 2*time.Millisecond, quota.usage[baseA])

	readQueryQuota = nil
	rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireResult(rsp, appErr, 12)
}
