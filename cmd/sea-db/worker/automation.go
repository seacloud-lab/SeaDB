package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	log "github.com/sirupsen/logrus"
)

const (
	// AutomationQueueCapacity counts waiting row events across all bases and rules.
	AutomationQueueCapacity  = 4096
	automationMessageLimit   = 200
	automationWindowLimit    = 1000
	automationWindowSize     = time.Minute
	automationPublishTimeout = 2 * time.Second
)

var activeAutomationWorker atomic.Pointer[automationWorker]

type queuedAutomationTask struct {
	batches []bm.AutomationBatch
	rows    int
}

type automationWindow struct {
	started time.Time
	used    int
}

type automationWorker struct {
	pool       *worker_pool.WorkerPool
	queueMu    sync.Mutex
	queuedRows int

	// Only the publishing goroutine accesses the per-base windows.
	lastCleanup time.Time
	windows     map[string]automationWindow
	now         func() time.Time
	publish     func(context.Context, []byte) error
}

func newAutomationWorker(now func() time.Time, publish func(context.Context, []byte) error) *automationWorker {
	return &automationWorker{
		windows: make(map[string]automationWindow), now: now, publish: publish,
	}
}

func startAutomationWorker() {
	if option.Redis.Host == "" {
		return
	}
	publisher := automationRedisPublisher{
		addr:     net.JoinHostPort(option.Redis.Host, option.Redis.Port),
		password: option.Redis.Password,
	}
	newAutomationWorker(time.Now, publisher.publish).start()
}

func (w *automationWorker) start() {
	w.pool = worker_pool.NewWorkerPool(1, func(ctx context.Context, obj worker_pool.Task) error {
		task := obj.(queuedAutomationTask)
		w.queueMu.Lock()
		w.queuedRows -= task.rows
		w.queueMu.Unlock()
		return w.handleTask(ctx, task.batches)
	}, nil)
	activeAutomationWorker.Store(w)
}

func stopAutomationWorker() {
	if w := activeAutomationWorker.Swap(nil); w != nil {
		w.pool.Shutdown()
	}
}

// AddAutomationTask takes ownership of all matches for one completed write.
func AddAutomationTask(batches []bm.AutomationBatch) {
	w := activeAutomationWorker.Load()
	if w == nil {
		return
	}
	dropped, err := w.enqueue(batches)
	if err != nil {
		log.Warnf("failed to enqueue automation task for base %s table %s: dropped %d row events: %v", batches[0].BaseID, batches[0].TableID, dropped, err)
	} else if dropped > 0 {
		log.Warnf("automation row queue full for base %s table %s: dropped %d row events", batches[0].BaseID, batches[0].TableID, dropped)
	}
}

func (w *automationWorker) enqueue(batches []bm.AutomationBatch) (int, error) {
	w.queueMu.Lock()
	defer w.queueMu.Unlock()

	var task queuedAutomationTask
	var dropped int
	for i, batch := range batches {
		n := min(len(batch.RowPKs), AutomationQueueCapacity-w.queuedRows-task.rows)
		dropped += len(batch.RowPKs) - n
		if n == 0 {
			continue
		}
		if n < len(batch.RowPKs) {
			batches[i].RowPKs = slices.Clone(batch.RowPKs[:n])
		}
		task.rows += n
		task.batches = batches[:i+1]
	}
	if task.rows == 0 {
		return dropped, nil
	}
	if dropped > 0 {
		// Keep the queued prefix independent of the discarded groups.
		task.batches = slices.Clone(task.batches)
	}
	if err := w.pool.Enqueue(task); err != nil {
		return task.rows + dropped, err
	}
	w.queuedRows += task.rows
	return dropped, nil
}

func (w *automationWorker) handleTask(ctx context.Context, batches []bm.AutomationBatch) error {
	for _, batch := range batches {
		for len(batch.RowPKs) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			count := min(automationMessageLimit, len(batch.RowPKs))
			allowed := w.reserve(batch.BaseID, count)
			if allowed > 0 {
				w.publishBatch(ctx, batch, allowed)
			}
			if allowed < count {
				log.Warnf("automation notification rate limit for base %s: dropped %d row events", batch.BaseID, len(batch.RowPKs)-allowed)
				break
			}
			batch.RowPKs = batch.RowPKs[allowed:]
		}
	}
	return nil
}

func (w *automationWorker) reserve(baseID string, count int) int {
	now := w.now()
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

type automationNotification struct {
	BaseID  string   `json:"base_id"`
	TableID string   `json:"table_id"`
	RuleID  string   `json:"rule_id"`
	Event   string   `json:"event"`
	RowPKs  []string `json:"row_pks"`
}

func (w *automationWorker) publishBatch(ctx context.Context, batch bm.AutomationBatch, count int) {
	notification := automationNotification{
		BaseID: batch.BaseID, TableID: batch.TableID, RuleID: batch.RuleID, Event: batch.Event,
		RowPKs: make([]string, count),
	}
	for i, pk := range batch.RowPKs[:count] {
		notification.RowPKs[i] = strconv.FormatUint(pk, 10)
	}
	payload, err := json.Marshal(notification)
	if err != nil {
		log.Warnf("failed to encode automation notification for base %s: dropped %d row events", batch.BaseID, count)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, automationPublishTimeout)
	defer cancel()
	if err := w.publish(ctx, payload); err != nil {
		log.Warnf("failed to publish automation notification for base %s (%d row events): %v", batch.BaseID, count, err)
	}
}

const automationRedisChannel = "seadb:automation-rule-triggered"

type automationRedisPublisher struct {
	addr     string
	password string
}

func (p automationRedisPublisher) publish(ctx context.Context, payload []byte) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", p.addr)
	if err != nil {
		return fmt.Errorf("redis connect: %w", automationRedisIOError(ctx, err))
	}
	defer conn.Close()
	return publishAutomationRESP(ctx, conn, p.password, payload)
}

func publishAutomationRESP(ctx context.Context, conn net.Conn, password string, payload []byte) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return fmt.Errorf("redis set deadline: %w", automationRedisIOError(ctx, err))
		}
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	if password != "" {
		reply, err := exchangeAutomationRESP(ctx, reader, writer, "AUTH", []byte(password))
		if err != nil {
			return err
		}
		if string(reply) != "+OK" {
			return errors.New("redis AUTH: invalid response")
		}
	}

	reply, err := exchangeAutomationRESP(ctx, reader, writer, "PUBLISH", []byte(automationRedisChannel), payload)
	if err != nil {
		return err
	}
	if reply[0] != ':' {
		return errors.New("redis PUBLISH: invalid response")
	}
	if count, err := strconv.ParseInt(string(reply[1:]), 10, 64); err != nil || count < 0 {
		return errors.New("redis PUBLISH: invalid subscriber count")
	}
	return nil
}

func exchangeAutomationRESP(ctx context.Context, reader *bufio.Reader, writer *bufio.Writer, command string, args ...[]byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fmt.Fprintf(writer, "*%d\r\n$%d\r\n%s\r\n", 1+len(args), len(command), command)
	for _, arg := range args {
		fmt.Fprintf(writer, "$%d\r\n", len(arg))
		writer.Write(arg)
		writer.WriteString("\r\n")
	}
	if err := writer.Flush(); err != nil {
		return nil, fmt.Errorf("redis %s write: %w", command, automationRedisIOError(ctx, err))
	}

	// Only short simple strings, integers and errors are expected from Redis.
	reply, err := reader.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, fmt.Errorf("redis %s: invalid response", command)
	}
	if err != nil {
		return nil, fmt.Errorf("redis %s read: %w", command, automationRedisIOError(ctx, err))
	}
	if len(reply) < 3 || reply[len(reply)-2] != '\r' {
		return nil, fmt.Errorf("redis %s: invalid response", command)
	}
	if reply[0] == '-' {
		return nil, fmt.Errorf("redis %s: server rejected command", command)
	}
	return reply[:len(reply)-2], nil
}

func automationRedisIOError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return context.DeadlineExceeded
	}
	return errors.New("network I/O failed")
}
