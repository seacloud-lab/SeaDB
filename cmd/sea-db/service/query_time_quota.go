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
	active      map[string]map[*queryReservation]struct{}
	budget      time.Duration
	reserveTime time.Duration
	now         func() time.Time
}

type queryReservation struct {
	quota        *queryTimeQuota
	baseID       string
	reservedTime time.Duration
	startTime    time.Time
}

func initReadQueryQuota() {
	if !option.General.EnableQueryRateLimit {
		readQueryQuota = nil
		return
	}

	percent := option.General.QueryRateLimitPercent
	concurrencyBase := 2 * runtime.GOMAXPROCS(0)
	budget := max(time.Duration(float64(queryTimeWindow)*float64(concurrencyBase)*percent), time.Nanosecond)
	reserveTime := queryTimeWindow
	if timeout := option.General.RequestTimeout; timeout > 0 {
		reserveTime = budget
		if int64(timeout) <= int64(budget/time.Second) {
			reserveTime = time.Duration(timeout) * time.Second
		}
	}
	readQueryQuota = newQueryTimeQuota(budget, reserveTime, time.Now)
	log.Infof("read query time quota enabled: rate_limit_percent=%g window=%s concurrency_base=%d budget=%s reserve_time=%s",
		percent, queryTimeWindow, concurrencyBase, budget, readQueryQuota.reserveTime)
}

func newQueryTimeQuota(budget, reserveTime time.Duration, now func() time.Time) *queryTimeQuota {
	return &queryTimeQuota{
		windowStart: now(),
		usage:       make(map[string]time.Duration),
		active:      make(map[string]map[*queryReservation]struct{}),
		budget:      budget,
		reserveTime: min(budget, reserveTime),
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

// advanceWindow preserves the initial window boundaries and active reservations.
// The caller holds q.mu.
func (q *queryTimeQuota) advanceWindow(now time.Time) {
	if elapsed := now.Sub(q.windowStart); elapsed >= queryTimeWindow {
		q.windowStart = q.windowStart.Add(elapsed - elapsed%queryTimeWindow)
		q.usage = make(map[string]time.Duration)
	}
}

func (q *queryTimeQuota) reserve(baseID string) (*queryReservation, int) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := q.now()
	q.advanceWindow(now)
	occupied := q.usage[baseID]
	for reservation := range q.active[baseID] {
		reserved := reservation.reservedTime
		if !reservation.startTime.IsZero() {
			reserved = max(reserved, now.Sub(reservation.startTime))
		}
		occupied += reserved
	}
	available := q.budget - occupied
	if available <= 0 {
		remaining := q.windowStart.Add(queryTimeWindow).Sub(now)
		return nil, int((remaining + time.Second - 1) / time.Second)
	}

	reservation := &queryReservation{quota: q, baseID: baseID, reservedTime: min(q.reserveTime, available)}
	if q.active[baseID] == nil {
		q.active[baseID] = make(map[*queryReservation]struct{})
	}
	q.active[baseID][reservation] = struct{}{}
	return reservation, 0
}

func (q *queryTimeQuota) checkAndReserve(w http.ResponseWriter, baseID string) (*queryReservation, *appError) {
	if q == nil {
		return nil, nil
	}
	reservation, retry := q.reserve(baseID)
	if retry > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retry))
		readQueryLimitedTotal.Inc()
		return nil, &appError{
			Code:    http.StatusTooManyRequests,
			Message: "query time limit exceeded for this base",
		}
	}
	return reservation, nil
}

func (r *queryReservation) begin() time.Time {
	q := r.quota
	q.mu.Lock()
	defer q.mu.Unlock()

	r.startTime = q.now()
	return r.startTime
}

func (r *queryReservation) finish(elapsed time.Duration) {
	q := r.quota
	q.mu.Lock()
	q.advanceWindow(q.now())
	delete(q.active[r.baseID], r)
	if len(q.active[r.baseID]) == 0 {
		delete(q.active, r.baseID)
	}
	if elapsed == 0 {
		q.mu.Unlock()
		return
	}
	previous := q.usage[r.baseID]
	used := previous + elapsed
	q.usage[r.baseID] = used
	q.mu.Unlock()

	if previous < q.budget && used >= q.budget {
		log.Warnf("base %s reached the read query time budget: used=%s budget=%s", r.baseID, used, q.budget)
	}
}

// releaseIfNotStarted releases the reservation if opening the Base failed.
func (r *queryReservation) releaseIfNotStarted() {
	if r != nil && r.startTime.IsZero() {
		r.finish(0)
	}
}

func (r *queryReservation) runQuery(ctx context.Context, bases *optimizer.Bases, uid string, req *QueryRequest, tx kv.Txn) (*sqltypes.OutputMetadata, []byte, error) {
	if r != nil {
		start := r.begin()
		defer func() {
			r.finish(r.quota.now().Sub(start))
		}()
	}
	return RunQuery(ctx, bases, "", uid, req, false, tx)
}
