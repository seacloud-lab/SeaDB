package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/stretchr/testify/require"
)

func TestAutomationWorkerQueueCapacity(t *testing.T) {
	w := newAutomationWorker(time.Now, nil)
	t.Cleanup(w.cancel)

	batches := make([]basemanager.AutomationBatch, 20, 24)
	for i := range batches {
		batches[i] = basemanager.AutomationBatch{RowPKs: make([]uint64, 200)}
	}
	batches = append(batches,
		basemanager.AutomationBatch{RowPKs: make([]uint64, 94)},
		basemanager.AutomationBatch{RuleID: "prefix", RowPKs: []uint64{42, 42, 7, 8}},
		basemanager.AutomationBatch{RuleID: "dropped", RowPKs: []uint64{9}},
	)
	w.enqueue(batches)
	require.Equal(t, 4096, w.queuedRows)
	first, dropped := w.dequeue()
	require.Len(t, first.RowPKs, 200)
	require.Equal(t, 3, dropped)

	// Dequeue releases row slots, not one slot per message.
	refill := basemanager.AutomationBatch{RuleID: "refill", RowPKs: make([]uint64, 200)}
	w.enqueue([]basemanager.AutomationBatch{refill})
	require.Equal(t, 4096, w.queuedRows)
	for i := 1; i < 21; i++ {
		batch, dropped := w.dequeue()
		require.Equal(t, batches[i], batch)
		require.Zero(t, dropped)
	}
	prefix, dropped := w.dequeue()
	require.Zero(t, dropped)
	require.Equal(t, "prefix", prefix.RuleID)
	require.Equal(t, []uint64{42, 42}, prefix.RowPKs)
	last, dropped := w.dequeue()
	require.Zero(t, dropped)
	require.Equal(t, refill, last)
	require.Zero(t, w.queuedRows)
}

func TestAutomationWorkerPerBaseQuota(t *testing.T) {
	started := time.Unix(1000, 0)
	now := started
	var published []automationNotification
	w := newAutomationWorker(func() time.Time { return now }, func(_ context.Context, payload []byte) error {
		var event automationNotification
		require.NoError(t, json.Unmarshal(payload, &event))
		published = append(published, event)
		return nil
	})
	t.Cleanup(w.cancel)

	batch := basemanager.AutomationBatch{BaseID: "base-a", TableID: "0001", RuleID: "rule-a", Event: "update", RowPKs: make([]uint64, 200)}
	for i := 0; i < 4; i++ {
		w.publishBatch(batch)
		require.Len(t, published, i+1)
		require.Len(t, published[i].RowPKs, 200)
	}
	now = started.Add(30 * time.Second)
	batch.RowPKs = batch.RowPKs[:198]
	w.publishBatch(batch)
	require.Len(t, published, 5)
	require.Len(t, published[4].RowPKs, 198)

	batch.TableID, batch.RuleID, batch.Event = "0002", "rule-b", "insert"
	batch.RowPKs = []uint64{42, 7, 42}
	w.publishBatch(batch)
	require.Len(t, published, 6)
	require.Equal(t, []string{"42", "7"}, published[5].RowPKs)

	other := batch
	other.BaseID = "base-b"
	w.publishBatch(other)
	require.Len(t, published, 7)
	require.Equal(t, "base-b", published[6].BaseID)
	require.Equal(t, []string{"42", "7", "42"}, published[6].RowPKs)

	now = started.Add(time.Minute - time.Nanosecond)
	w.publishBatch(batch)
	require.Len(t, published, 7)
	now = started.Add(time.Minute)
	w.publishBatch(batch)
	require.Len(t, published, 8)
	require.Equal(t, []string{"42", "7", "42"}, published[7].RowPKs)
}

func TestAutomationWorkerPublishesUint64PrimaryKeys(t *testing.T) {
	var published []byte
	w := newAutomationWorker(time.Now, func(_ context.Context, payload []byte) error {
		published = payload
		return nil
	})
	t.Cleanup(w.cancel)
	w.publishBatch(basemanager.AutomationBatch{
		BaseID: "base", TableID: "0001", RuleID: "rule", Event: "insert",
		RowPKs: []uint64{1<<53 + 1, math.MaxUint64, 0, 1<<53 + 1},
	})
	require.JSONEq(t, `{
		"base_id":"base", "table_id":"0001", "rule_id":"rule", "event":"insert",
		"row_pks":["9007199254740993","18446744073709551615","0","9007199254740993"]
	}`, string(published))
}

func TestAutomationWorkerPublishFailureDoesNotRetryOrRefund(t *testing.T) {
	var attempted [][]byte
	marker := make(chan struct{})
	w := newAutomationWorker(func() time.Time { return time.Unix(1000, 0) }, func(_ context.Context, payload []byte) error {
		attempted = append(attempted, payload)
		if len(attempted) == 1 {
			return errors.New("publish failed")
		}
		var event automationNotification
		if err := json.Unmarshal(payload, &event); err != nil {
			return err
		}
		if event.BaseID == "other-base" {
			close(marker)
		}
		return nil
	})
	var batches []basemanager.AutomationBatch
	for _, rule := range []string{"failed", "next-1", "next-2", "next-3", "next-4"} {
		batches = append(batches, basemanager.AutomationBatch{BaseID: "base", RuleID: rule, RowPKs: make([]uint64, 200)})
	}
	batches = append(batches,
		basemanager.AutomationBatch{BaseID: "base", RuleID: "over-quota", RowPKs: []uint64{1}},
		basemanager.AutomationBatch{BaseID: "other-base", RuleID: "marker", RowPKs: []uint64{2}},
	)
	w.enqueue(batches)
	go w.run()
	t.Cleanup(w.shutdown)
	select {
	case <-marker:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not reach the last batch")
	}
	w.shutdown()

	var rules []string
	for _, payload := range attempted {
		var event automationNotification
		require.NoError(t, json.Unmarshal(payload, &event))
		rules = append(rules, event.RuleID)
	}
	require.Equal(t, []string{"failed", "next-1", "next-2", "next-3", "next-4", "marker"}, rules)
}

func TestAutomationWorkerShutdownCancelsPublish(t *testing.T) {
	entered := make(chan struct{}, 2)
	canceled := make(chan error, 2)
	var w *automationWorker
	w = newAutomationWorker(time.Now, func(ctx context.Context, _ []byte) error {
		entered <- struct{}{}
		<-w.ctx.Done()
		<-ctx.Done()
		canceled <- ctx.Err()
		return ctx.Err()
	})
	w.enqueue([]basemanager.AutomationBatch{
		{BaseID: "base", RowPKs: []uint64{1}},
		{BaseID: "base", RowPKs: []uint64{2}},
	})
	go w.run()
	t.Cleanup(w.shutdown)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not start")
	}
	w.shutdown()
	select {
	case err := <-canceled:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Fatal("publisher was not canceled")
	}
	require.Empty(t, entered)
	require.Empty(t, w.queue)
}

func TestPublishAutomationRESP(t *testing.T) {
	const password = "secret-密码\r\n"
	const auth = "*2\r\n$4\r\nAUTH\r\n$15\r\n" + password + "\r\n"
	const payload = `{"row_pks":["42"]}`
	const publish = "*3\r\n$7\r\nPUBLISH\r\n$31\r\nseadb:automation-rule-triggered\r\n$18\r\n" + payload + "\r\n"
	type exchange struct{ request, reply string }
	for _, tc := range []struct {
		name      string
		password  string
		exchanges []exchange
		wantErr   string
	}{
		{
			name: "auth and zero subscribers", password: password,
			exchanges: []exchange{{auth, "+OK\r\n"}, {publish, ":0\r\n"}},
		},
		{
			name: "no auth", exchanges: []exchange{{publish, ":3\r\n"}},
		},
		{
			name: "auth rejection is redacted", password: password,
			exchanges: []exchange{{auth, "-ERR secret-密码 rejected\r\n"}},
			wantErr:   "redis AUTH: server rejected command",
		},
		{
			name:      "publish rejection is redacted",
			exchanges: []exchange{{publish, "-ERR internal peer details\r\n"}},
			wantErr:   "redis PUBLISH: server rejected command",
		},
		{
			name:      "malformed reply is redacted",
			exchanges: []exchange{{publish, ":peer details\r\n"}},
			wantErr:   "redis PUBLISH: invalid subscriber count",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, peer := net.Pipe()
			defer client.Close()
			defer peer.Close()
			deadline, _ := ctx.Deadline()
			require.NoError(t, peer.SetDeadline(deadline))
			serverDone := make(chan error, 1)
			go func() {
				for i, step := range tc.exchanges {
					if err := readAutomationRequest(peer, step.request); err != nil {
						serverDone <- fmt.Errorf("request %d: %w", i, err)
						return
					}
					if _, err := io.WriteString(peer, step.reply); err != nil {
						serverDone <- err
						return
					}
				}
				serverDone <- nil
			}()

			err := publishAutomationRESP(ctx, client, tc.password, []byte(payload))
			require.NoError(t, <-serverDone)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.wantErr)
			}
		})
	}
}

func TestPublishAutomationRESPCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	published := make(chan error, 1)
	go func() {
		published <- publishAutomationRESP(ctx, client, "", []byte("{}"))
	}()
	require.NoError(t, readAutomationRequest(peer, "*3\r\n$7\r\nPUBLISH\r\n$31\r\nseadb:automation-rule-triggered\r\n$2\r\n{}\r\n"))
	cancel()
	select {
	case err := <-published:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not unblock the connection")
	}
}

func TestPublishAutomationRESPDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	client, peer := net.Pipe()
	defer client.Close()
	defer peer.Close()

	// The peer does not read or respond.
	require.ErrorIs(t, publishAutomationRESP(ctx, client, "", []byte("{}")), context.DeadlineExceeded)
}

func readAutomationRequest(peer net.Conn, want string) error {
	got := make([]byte, len(want))
	if _, err := io.ReadFull(peer, got); err != nil {
		return err
	}
	if string(got) != want {
		return fmt.Errorf("unexpected RESP command framing: %q", got)
	}
	return nil
}
