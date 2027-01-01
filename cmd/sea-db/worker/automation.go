package worker

import (
	"context"
	"encoding/json"
	"maps"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/go-redis/redis/v8"
	log "github.com/sirupsen/logrus"
)

const (
	automationRedisChannel   = "seadb:automation-rule-triggered"
	automationWindowLimit    = 1000
	automationWindowSize     = time.Minute
	automationPublishTimeout = 2 * time.Second
)

var activeAutomationWorker atomic.Pointer[automationWorker]

type automationWindow struct {
	started time.Time
	used    int
}

type automationWorker struct {
	pool   *worker_pool.WorkerPool
	client *redis.Client

	// Only the publishing goroutine accesses the per-base windows.
	lastCleanup time.Time
	windows     map[string]automationWindow
}

type automationNotification struct {
	BaseID  string   `json:"base_id"`
	TableID string   `json:"table_id"`
	RuleID  string   `json:"rule_id"`
	Event   string   `json:"event"`
	RowPKs  []string `json:"row_pks"`
}

func startAutomationWorker() {
	if option.Redis.Host == "" {
		return
	}
	w := &automationWorker{
		client: redis.NewClient(&redis.Options{
			Addr:       net.JoinHostPort(option.Redis.Host, option.Redis.Port),
			Password:   option.Redis.Password,
			MaxRetries: -1,
		}),
		windows: make(map[string]automationWindow),
	}
	w.pool = worker_pool.NewWorkerPool(1, w.handle, nil)
	activeAutomationWorker.Store(w)
}

func stopAutomationWorker() {
	if w := activeAutomationWorker.Swap(nil); w != nil {
		w.pool.Shutdown()
		w.client.Close()
	}
}

// AddAutomationTask takes ownership of all matches for one completed write.
func AddAutomationTask(task *bm.AutomationTask) {
	w := activeAutomationWorker.Load()
	if w == nil {
		return
	}
	if err := w.pool.Enqueue(task); err != nil {
		log.Warnf("failed to enqueue automation task for base %s table %s: %v", task.BaseID, task.TableID, err)
	}
}

func (w *automationWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task := obj.(*bm.AutomationTask)
	for _, trigger := range task.Triggers {
		if err := ctx.Err(); err != nil {
			return err
		}
		count := len(trigger.RowPKs)
		allowed := w.reserve(task.BaseID, count, time.Now())
		if allowed < count {
			log.Warnf("automation notification rate limit for base %s: dropped %d row events", task.BaseID, count-allowed)
		}
		if allowed == 0 {
			continue
		}

		notification := automationNotification{
			BaseID: task.BaseID, TableID: task.TableID, RuleID: trigger.RuleID, Event: trigger.Event,
			RowPKs: make([]string, allowed),
		}
		for i, pk := range trigger.RowPKs[:allowed] {
			notification.RowPKs[i] = strconv.FormatUint(pk, 10)
		}
		payload, err := json.Marshal(notification)
		if err != nil {
			log.Warnf("failed to encode automation notification for base %s: %v", task.BaseID, err)
			continue
		}
		publishCtx, cancel := context.WithTimeout(ctx, automationPublishTimeout)
		err = w.client.Publish(publishCtx, automationRedisChannel, payload).Err()
		cancel()
		if err != nil {
			// Redis errors may include credentials or other server-provided details.
			log.Warnf("failed to publish automation notification for base %s (%d row events): %T", task.BaseID, allowed, err)
		}
	}
	return nil
}

func (w *automationWorker) reserve(baseID string, count int, now time.Time) int {
	if now.Sub(w.lastCleanup) >= automationWindowSize {
		maps.DeleteFunc(w.windows, func(_ string, window automationWindow) bool {
			return now.Sub(window.started) >= automationWindowSize
		})
		w.lastCleanup = now
	}
	window, exists := w.windows[baseID]
	if !exists || now.Sub(window.started) >= automationWindowSize {
		window = automationWindow{started: now}
	}
	allowed := min(count, automationWindowLimit-window.used)
	window.used += allowed
	w.windows[baseID] = window
	return allowed
}
