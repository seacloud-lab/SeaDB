package service

import (
	"context"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
)

const queryTimeWindow = 5 * time.Minute

var readQueryQuota *queryTimeQuota

type queryTimeQuota struct {
	mu          sync.Mutex
	windowStart time.Time
	usage       map[string]time.Duration
	budget      time.Duration
	now         func() time.Time
}

func initReadQueryQuota() {
	if !option.General.EnableQueryRateLimit {
		readQueryQuota = nil
		return
	}

	percent := option.General.QueryRateLimitPercent
	concurrencyBase := 2 * runtime.GOMAXPROCS(0)
	budget := max(time.Duration(float64(queryTimeWindow)*float64(concurrencyBase)*percent), time.Nanosecond)
	readQueryQuota = newQueryTimeQuota(budget, time.Now)
	log.Infof("read query time quota enabled: rate_limit_percent=%g window=%s concurrency_base=%d budget=%s",
		percent, queryTimeWindow, concurrencyBase, budget)
}

func newQueryTimeQuota(budget time.Duration, now func() time.Time) *queryTimeQuota {
	return &queryTimeQuota{
		windowStart: now(),
		usage:       make(map[string]time.Duration),
		budget:      budget,
		now:         now,
	}
}

func quotaForReadQuery(node ast.Node) *queryTimeQuota {
	switch node.(type) {
	case *ast.SelectStmt, *ast.ExplainStmt:
		return readQueryQuota
	default:
		return nil
	}
}

// advanceWindow preserves the initial window boundaries. The caller holds q.mu.
func (q *queryTimeQuota) advanceWindow(now time.Time) {
	if elapsed := now.Sub(q.windowStart); elapsed >= queryTimeWindow {
		q.windowStart = q.windowStart.Add(elapsed - elapsed%queryTimeWindow)
		q.usage = make(map[string]time.Duration)
	}
}

func (q *queryTimeQuota) retryAfter(baseID string) int {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := q.now()
	q.advanceWindow(now)
	if q.usage[baseID] < q.budget {
		return 0
	}
	remaining := q.windowStart.Add(queryTimeWindow).Sub(now)
	return int((remaining + time.Second - 1) / time.Second)
}

func (q *queryTimeQuota) record(baseID string, elapsed time.Duration) {
	q.mu.Lock()
	q.advanceWindow(q.now())
	previous := q.usage[baseID]
	used := previous + elapsed
	q.usage[baseID] = used
	q.mu.Unlock()

	if previous < q.budget && used >= q.budget {
		log.Warnf("base %s reached the read query time budget: used=%s budget=%s", baseID, used, q.budget)
	}
}

func (q *queryTimeQuota) check(w http.ResponseWriter, baseID string) *appError {
	if q == nil {
		return nil
	}
	if retry := q.retryAfter(baseID); retry > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retry))
		readQueryLimitedTotal.Inc()
		return &appError{
			Code:    http.StatusTooManyRequests,
			Message: "query time limit exceeded for this base",
		}
	}
	return nil
}

func (q *queryTimeQuota) runQuery(ctx context.Context, bases *optimizer.Bases, baseID, uid string, req *QueryRequest, tx kv.Txn) (*sqltypes.OutputMetadata, []byte, error) {
	if q != nil {
		start := q.now()
		defer func() {
			q.record(baseID, q.now().Sub(start))
		}()
	}
	return RunQuery(ctx, bases, "", uid, req, false, tx)
}
