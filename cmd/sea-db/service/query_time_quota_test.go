package service

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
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

func reserveQuery(t *testing.T, quota *queryTimeQuota, baseID string) *queryReservation {
	t.Helper()
	reservation, retry := quota.reserve(baseID)
	require.Zero(t, retry)
	require.NotNil(t, reservation)
	return reservation
}

func requireQuotaRetry(t *testing.T, quota *queryTimeQuota, retryAfter int, baseID string) {
	t.Helper()
	reservation, retry := quota.reserve(baseID)
	require.Nil(t, reservation)
	require.Equal(t, retryAfter, retry)
}

func TestQueryTimeQuotaWindow(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	quota := newQueryTimeQuota(10*time.Second, time.Second, func() time.Time { return now })

	reserveQuery(t, quota, "a").finish(9 * time.Second)
	reserveQuery(t, quota, "a").finish(time.Second)
	requireQuotaRetry(t, quota, 300, "a")
	reserveQuery(t, quota, "b").releaseIfNotStarted()

	now = start.Add(queryTimeWindow - time.Millisecond)
	requireQuotaRetry(t, quota, 1, "a")
	now = start.Add(queryTimeWindow)
	reserveQuery(t, quota, "a").releaseIfNotStarted()

	now = start.Add(4*queryTimeWindow + 3*time.Second)
	reserveQuery(t, quota, "a").finish(10 * time.Second)
	requireQuotaRetry(t, quota, 297, "a")
}

func TestQueryTimeQuotaConcurrentRecords(t *testing.T) {
	const queries = 100
	quota := newQueryTimeQuota(queries*time.Millisecond, time.Millisecond, func() time.Time { return time.Unix(0, 0) })
	var wg sync.WaitGroup
	for range queries {
		wg.Go(func() {
			reservation, retry := quota.reserve("base")
			if reservation == nil {
				t.Errorf("unexpected retry after %d", retry)
				return
			}
			reservation.finish(time.Millisecond)
		})
	}
	wg.Wait()

	require.Equal(t, time.Duration(queries)*time.Millisecond, quota.usage["base"])
	require.Empty(t, quota.active)
}

func TestQueryTimeQuotaConcurrentAdmission(t *testing.T) {
	const queries = 20
	quota := newQueryTimeQuota(10*time.Second, 5*time.Second, func() time.Time { return time.Unix(0, 0) })
	admitted := make(chan *queryReservation, queries)

	var wg sync.WaitGroup
	for range queries {
		wg.Go(func() {
			reservation, retry := quota.reserve("base")
			if reservation == nil {
				if retry != 300 {
					t.Errorf("unexpected retry after %d", retry)
				}
				return
			}
			reservation.begin()
			admitted <- reservation
		})
	}
	wg.Wait()
	close(admitted)

	require.Len(t, admitted, 2)
	require.Len(t, quota.active["base"], 2)
	require.Empty(t, quota.usage)
	requireQuotaRetry(t, quota, 300, "base")
	reserveQuery(t, quota, "other").releaseIfNotStarted()

	for reservation := range admitted {
		reservation.finish(2 * time.Second)
	}
	require.Equal(t, 4*time.Second, quota.usage["base"])
	require.Empty(t, quota.active)
	reserveQuery(t, quota, "base").releaseIfNotStarted()
}

func TestQueryTimeQuotaLowBudgetAdmission(t *testing.T) {
	const queries = 20
	const budget = 6 * time.Second
	quota := newQueryTimeQuota(budget, 30*time.Second, func() time.Time { return time.Unix(0, 0) })
	first := reserveQuery(t, quota, "base")
	require.Equal(t, budget, first.reservedTime)
	first.finish(time.Millisecond)

	admitted := make(chan *queryReservation, queries)
	var wg sync.WaitGroup
	for range queries {
		wg.Go(func() {
			reservation, retry := quota.reserve("base")
			if reservation == nil {
				if retry != 300 {
					t.Errorf("unexpected retry after %d", retry)
				}
				return
			}
			reservation.begin()
			admitted <- reservation
		})
	}
	wg.Wait()
	close(admitted)

	require.Len(t, admitted, 1)
	second := <-admitted
	require.Equal(t, budget-time.Millisecond, second.reservedTime)
	requireQuotaRetry(t, quota, 300, "base")
	other := reserveQuery(t, quota, "other")
	require.Equal(t, budget, other.reservedTime)
	other.releaseIfNotStarted()
	second.finish(time.Millisecond)

	third := reserveQuery(t, quota, "base")
	require.Equal(t, budget-2*time.Millisecond, third.reservedTime)
	third.finish(time.Millisecond)
	require.Equal(t, 3*time.Millisecond, quota.usage["base"])
	require.Empty(t, quota.active)
}

func TestQueryTimeQuotaReservationSettlement(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	quota := newQueryTimeQuota(10*time.Second, 4*time.Second, func() time.Time { return now })

	running := reserveQuery(t, quota, "a")
	running.begin()
	opening := reserveQuery(t, quota, "a")
	partial := reserveQuery(t, quota, "a")
	require.Equal(t, 2*time.Second, partial.reservedTime)
	requireQuotaRetry(t, quota, 300, "a")
	opening.releaseIfNotStarted()
	replacement := reserveQuery(t, quota, "a")
	require.Equal(t, 4*time.Second, replacement.reservedTime)
	requireQuotaRetry(t, quota, 300, "a")
	replacement.releaseIfNotStarted()
	partial.releaseIfNotStarted()
	require.Len(t, quota.active["a"], 1)
	require.Empty(t, quota.usage)

	now = start.Add(7 * time.Second)
	partial = reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, partial.reservedTime)
	requireQuotaRetry(t, quota, 293, "a")
	partial.releaseIfNotStarted()
	running.finish(now.Sub(running.startTime))
	require.Equal(t, 7*time.Second, quota.usage["a"])
	require.Empty(t, quota.active)
	partial = reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, partial.reservedTime)
	requireQuotaRetry(t, quota, 293, "a")
	partial.releaseIfNotStarted()

	// An actual duration smaller than the reservation releases the unused time.
	short := reserveQuery(t, quota, "b")
	short.begin()
	now = now.Add(2 * time.Second)
	short.finish(now.Sub(short.startTime))
	require.Equal(t, 2*time.Second, quota.usage["b"])
	first := reserveQuery(t, quota, "b")
	second := reserveQuery(t, quota, "b")
	requireQuotaRetry(t, quota, 291, "b")
	first.releaseIfNotStarted()
	second.releaseIfNotStarted()
	require.Empty(t, quota.active)
	require.Equal(t, 2*time.Second, quota.usage["b"])
}

func TestQueryTimeQuotaActiveAcrossWindow(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	quota := newQueryTimeQuota(10*time.Second, 4*time.Second, func() time.Time { return now })
	reserveQuery(t, quota, "a").finish(7 * time.Second)

	now = start.Add(queryTimeWindow - 2*time.Second)
	running := reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, running.reservedTime)
	running.begin()
	requireQuotaRetry(t, quota, 2, "a")

	now = start.Add(queryTimeWindow + time.Second)
	other := reserveQuery(t, quota, "a")
	require.Equal(t, 4*time.Second, other.reservedTime)
	partial := reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, partial.reservedTime)
	require.Empty(t, quota.usage)
	require.Len(t, quota.active["a"], 3)
	requireQuotaRetry(t, quota, 299, "a")
	other.releaseIfNotStarted()
	partial.releaseIfNotStarted()

	now = start.Add(queryTimeWindow + 5*time.Second)
	partial = reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, partial.reservedTime)
	requireQuotaRetry(t, quota, 295, "a")
	partial.releaseIfNotStarted()
	running.finish(now.Sub(running.startTime))
	require.Empty(t, quota.active)
	require.Equal(t, 7*time.Second, quota.usage["a"])
	partial = reserveQuery(t, quota, "a")
	require.Equal(t, 3*time.Second, partial.reservedTime)
	requireQuotaRetry(t, quota, 295, "a")
	partial.releaseIfNotStarted()

	now = start.Add(2 * queryTimeWindow)
	reserveQuery(t, quota, "a").releaseIfNotStarted()
}

func TestQueryTimeQuotaQueryFailureRecordedInCompletionWindow(t *testing.T) {
	start := time.Unix(0, 0)
	now := start
	advanceOnRead := false
	quota := newQueryTimeQuota(10*time.Second, time.Second, func() time.Time {
		current := now
		if advanceOnRead {
			advanceOnRead = false
			now = start.Add(queryTimeWindow + 2*time.Second)
		}
		return current
	})

	node, err := parser.Parse("SELECT * FROM missing")
	require.NoError(t, err)
	reserveQuery(t, quota, "base").finish(4 * time.Second)
	now = start.Add(queryTimeWindow - 3*time.Second)
	reservation := reserveQuery(t, quota, "base")
	advanceOnRead = true
	_, _, err = reservation.runQuery(context.Background(), optimizer.NewBases(), "", &QueryRequest{Node: node}, nil)
	require.ErrorIs(t, err, optimizer.ErrCheckFailure)
	require.Equal(t, 5*time.Second, quota.usage["base"])
	require.Empty(t, quota.active)
}

func TestQueryTimeQuotaInitReservationTime(t *testing.T) {
	previousQuota, previousGeneral := readQueryQuota, *option.General
	t.Cleanup(func() {
		readQueryQuota = previousQuota
		*option.General = previousGeneral
	})
	option.General.EnableQueryRateLimit = true
	option.General.QueryRateLimitPercent = 0.25

	option.General.RequestTimeout = 30
	initReadQueryQuota()
	require.Equal(t, min(readQueryQuota.budget, 30*time.Second), readQueryQuota.reserveTime)
	option.General.RequestTimeout = 0
	initReadQueryQuota()
	require.Equal(t, min(readQueryQuota.budget, queryTimeWindow), readQueryQuota.reserveTime)
	option.General.RequestTimeout = math.MaxInt
	initReadQueryQuota()
	require.Equal(t, readQueryQuota.budget, readQueryQuota.reserveTime)
	option.General.EnableQueryRateLimit = false
	initReadQueryQuota()
	require.Nil(t, readQueryQuota)
}

func TestQueryTimeQuotaStatementScope(t *testing.T) {
	previous := readQueryQuota
	t.Cleanup(func() { readQueryQuota = previous })
	readQueryQuota = newQueryTimeQuota(time.Second, time.Second, time.Now)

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
	reservation, err := quotaForReadQuery(&ast.SelectStmt{}).checkAndReserve(rsp, "base")
	require.Nil(t, err)
	require.Nil(t, reservation)
	require.Empty(t, rsp.Header().Get("Retry-After"))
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
	readQueryQuota = newQueryTimeQuota(time.Second, time.Second, func() time.Time { return now })
	reserveQuery(t, readQueryQuota, baseID).finish(time.Second)
	now = now.Add(2 * time.Minute)

	rsp, appErr := callQuotaTestQuery(t, baseID, "SELECT * FROM t")
	requireQuotaRejection(t, rsp, appErr)
	require.Equal(t, "180", rsp.Header().Get("Retry-After"))
	require.Equal(t, time.Second, readQueryQuota.usage[baseID])
	require.Empty(t, readQueryQuota.active)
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
	quota := newQueryTimeQuota(time.Second, time.Second, func() time.Time {
		current := now
		now = now.Add(time.Second)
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
	require.Empty(t, quota.active)
	require.Empty(t, quota.usage)

	rsp, appErr := callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireResult(rsp, appErr, 11)
	require.Equal(t, time.Second, quota.usage[baseA])

	rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireQuotaRejection(t, rsp, appErr)

	// Base B retains its own budget when Base A is exhausted.
	rsp, appErr = callQuotaTestQuery(t, baseB, "SELECT score AS quota_value FROM quota_b")
	requireResult(rsp, appErr, 22)
	require.Equal(t, time.Second, quota.usage[baseB])
	rsp, appErr = callQuotaTestQuery(t, baseB, "SELECT score AS quota_value FROM quota_b")
	requireQuotaRejection(t, rsp, appErr)

	_, appErr = callQuotaTestQuery(t, baseA, "UPDATE quota_a SET score = 12 WHERE score = 11")
	require.Nil(t, appErr)
	require.Equal(t, time.Second, quota.usage[baseA])
	require.Empty(t, quota.active)

	readQueryQuota = nil
	rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
	requireResult(rsp, appErr, 12)

	now = time.Unix(0, 0)
	quota = newQueryTimeQuota(6*time.Second, 30*time.Second, func() time.Time {
		current := now
		now = now.Add(time.Millisecond)
		return current
	})
	readQueryQuota = quota
	for range 2 {
		rsp, appErr = callQuotaTestQuery(t, baseA, "SELECT score AS quota_value FROM quota_a")
		requireResult(rsp, appErr, 12)
	}
	require.Equal(t, 2*time.Millisecond, quota.usage[baseA])
	require.Empty(t, quota.active)
}
