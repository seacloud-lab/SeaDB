package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/basemanager"

	log "github.com/sirupsen/logrus"
)

const (
	automationQueueCapacity  = 4096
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
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	ready  chan struct{}

	mu          sync.Mutex
	queue       []basemanager.AutomationBatch
	queuedRows  int
	droppedRows int

	// Only the publishing goroutine accesses the per-base windows.
	windows map[string]automationWindow
	now     func() time.Time
	publish func(context.Context, []byte) error
}

func newAutomationWorker(now func() time.Time, publish func(context.Context, []byte) error) *automationWorker {
	ctx, cancel := context.WithCancel(context.Background())
	return &automationWorker{
		ctx: ctx, cancel: cancel, done: make(chan struct{}), ready: make(chan struct{}, 1),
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
	w := newAutomationWorker(time.Now, publisher.publish)
	go w.run()
	activeAutomationWorker.Store(w)
}

func stopAutomationWorker() {
	if w := activeAutomationWorker.Swap(nil); w != nil {
		w.shutdown()
	}
}

// EnqueueAutomationBatches accepts committed batches without waiting for Redis or queue space.
func EnqueueAutomationBatches(batches []basemanager.AutomationBatch) {
	if w := activeAutomationWorker.Load(); w != nil {
		w.enqueue(batches)
	}
}

func (w *automationWorker) enqueue(batches []basemanager.AutomationBatch) {
	w.mu.Lock()
	if w.ctx.Err() != nil {
		w.mu.Unlock()
		return
	}
	for _, batch := range batches {
		count := min(len(batch.RowPKs), automationQueueCapacity-w.queuedRows)
		w.droppedRows += len(batch.RowPKs) - count
		if count == 0 {
			continue
		}
		// Do not retain the backing array of a larger transaction group.
		batch.RowPKs = slices.Clone(batch.RowPKs[:count])
		w.queue = append(w.queue, batch)
		w.queuedRows += count
	}
	if w.queuedRows != 0 || w.droppedRows != 0 {
		w.signalReady()
	}
	w.mu.Unlock()
}

func (w *automationWorker) signalReady() {
	select {
	case w.ready <- struct{}{}:
	default:
	}
}

func (w *automationWorker) dequeue() (batch basemanager.AutomationBatch, dropped int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	dropped, w.droppedRows = w.droppedRows, 0
	if len(w.queue) == 0 {
		return batch, dropped
	}
	batch = w.queue[0]
	w.queue[0] = basemanager.AutomationBatch{}
	w.queue = w.queue[1:]
	w.queuedRows -= len(batch.RowPKs)
	if len(w.queue) == 0 {
		w.queue = nil
	} else {
		w.signalReady()
	}
	return batch, dropped
}

func (w *automationWorker) shutdown() {
	w.mu.Lock()
	w.cancel()
	w.queue = nil
	w.queuedRows = 0
	dropped := w.droppedRows
	w.droppedRows = 0
	w.mu.Unlock()
	<-w.done
	logAutomationQueueDrops(dropped)
}

func logAutomationQueueDrops(dropped int) {
	if dropped != 0 {
		log.Warnf("automation notification queue full: dropped %d row events", dropped)
	}
}

func (w *automationWorker) run() {
	defer close(w.done)
	ticker := time.NewTicker(automationWindowSize)
	defer ticker.Stop()
	for w.ctx.Err() == nil {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
			now := w.now()
			for baseID, window := range w.windows {
				if now.Sub(window.started) >= automationWindowSize {
					delete(w.windows, baseID)
				}
			}
		case <-w.ready:
			batch, dropped := w.dequeue()
			logAutomationQueueDrops(dropped)
			if len(batch.RowPKs) != 0 && w.ctx.Err() == nil {
				w.publishBatch(batch)
			}
		}
	}
}

func (w *automationWorker) reserve(baseID string, count int) int {
	now := w.now()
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

func (w *automationWorker) publishBatch(batch basemanager.AutomationBatch) {
	allowed := w.reserve(batch.BaseID, len(batch.RowPKs))
	if dropped := len(batch.RowPKs) - allowed; dropped != 0 {
		log.Warnf("automation notification rate limit for base %s: dropped %d row events", batch.BaseID, dropped)
	}
	if allowed == 0 {
		return
	}

	notification := automationNotification{
		BaseID: batch.BaseID, TableID: batch.TableID, RuleID: batch.RuleID, Event: batch.Event,
		RowPKs: make([]string, allowed),
	}
	for i, pk := range batch.RowPKs[:allowed] {
		notification.RowPKs[i] = strconv.FormatUint(pk, 10)
	}
	payload, err := json.Marshal(notification)
	if err != nil {
		log.Warnf("failed to encode automation notification for base %s: dropped %d row events", batch.BaseID, allowed)
		return
	}
	ctx, cancel := context.WithTimeout(w.ctx, automationPublishTimeout)
	defer cancel()
	if err := w.publish(ctx, payload); err != nil {
		log.Warnf("failed to publish automation notification for base %s (%d row events): %v", batch.BaseID, allowed, err)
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
