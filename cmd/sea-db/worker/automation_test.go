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

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/stretchr/testify/require"
)

func TestAutomationWorkerQueueAndShutdown(t *testing.T) {
	entered := make(chan []byte, 2)
	canceled := make(chan error, 2)
	w := newAutomationWorker(time.Now, func(ctx context.Context, payload []byte) error {
		entered <- payload
		<-ctx.Done()
		canceled <- ctx.Err()
		return ctx.Err()
	})
	w.start()
	t.Cleanup(stopAutomationWorker)
	AddAutomationTask([]bm.AutomationBatch{{BaseID: "base", RowPKs: make([]uint64, 201)}})
	select {
	case payload := <-entered:
		var event automationNotification
		require.NoError(t, json.Unmarshal(payload, &event))
		require.Len(t, event.RowPKs, 200)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not receive task")
	}

	// The task queue can fill before the row budget is exhausted.
	for range 256 {
		dropped, err := w.enqueue([]bm.AutomationBatch{{BaseID: "base", RowPKs: []uint64{1}}})
		require.NoError(t, err)
		require.Zero(t, dropped)
	}
	dropped, err := w.enqueue([]bm.AutomationBatch{{BaseID: "base", RowPKs: []uint64{2, 3}}})
	require.ErrorIs(t, err, worker_pool.ErrQueueOverflow)
	require.Equal(t, 2, dropped)
	w.queueMu.Lock()
	queued := w.queuedRows
	w.queueMu.Unlock()
	require.Equal(t, 256, queued)

	stopAutomationWorker()
	require.ErrorIs(t, <-canceled, context.Canceled)
	require.Empty(t, entered)
}

func TestAutomationWorkerQueueCapacity(t *testing.T) {
	now := time.Unix(1000, 0)
	published := make(chan []byte, 4)
	release := make(chan struct{})
	w := newAutomationWorker(func() time.Time { return now }, func(ctx context.Context, payload []byte) error {
		published <- payload
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	w.windows["busy"] = automationWindow{started: now, used: automationWindowLimit}
	w.start()
	t.Cleanup(stopAutomationWorker)
	next := func() automationNotification {
		t.Helper()
		var event automationNotification
		select {
		case payload := <-published:
			require.NoError(t, json.Unmarshal(payload, &event))
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not publish")
		}
		return event
	}

	AddAutomationTask([]bm.AutomationBatch{{BaseID: "first", RowPKs: []uint64{1}}})
	require.Equal(t, "first", next().BaseID)
	// The publisher is blocked, but its in-flight row has already freed a slot.
	dropped, err := w.enqueue([]bm.AutomationBatch{{BaseID: "busy", RowPKs: make([]uint64, 4093)}})
	require.NoError(t, err)
	require.Zero(t, dropped)
	dropped, err = w.enqueue([]bm.AutomationBatch{
		{BaseID: "other", RuleID: "whole", RowPKs: []uint64{5}},
		{BaseID: "other", RuleID: "prefix", RowPKs: []uint64{42, 42, 7}},
		{BaseID: "other", RuleID: "dropped", RowPKs: []uint64{8}},
	})
	require.NoError(t, err)
	require.Equal(t, 2, dropped)
	dropped, err = w.enqueue([]bm.AutomationBatch{{BaseID: "full", RowPKs: []uint64{9}}})
	require.NoError(t, err)
	require.Equal(t, 1, dropped)

	close(release)
	require.Equal(t, automationNotification{BaseID: "other", RuleID: "whole", RowPKs: []string{"5"}}, next())
	require.Equal(t, automationNotification{BaseID: "other", RuleID: "prefix", RowPKs: []string{"42", "42"}}, next())
	stopAutomationWorker()
	require.Zero(t, w.queuedRows)
	require.Empty(t, published)
}

func TestAutomationWorkerSplitsEachGroup(t *testing.T) {
	var published []automationNotification
	w := newAutomationWorker(time.Now, func(_ context.Context, payload []byte) error {
		var event automationNotification
		require.NoError(t, json.Unmarshal(payload, &event))
		published = append(published, event)
		return nil
	})
	pks := make([]uint64, 201)
	want := make([]string, 200)
	for i := range want {
		pks[i] = uint64(i + 1)
		want[i] = fmt.Sprint(i + 1)
	}
	pks[200] = pks[199]
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{
		{BaseID: "base", RuleID: "a", Event: "update", RowPKs: pks},
		{BaseID: "base", RuleID: "b", Event: "insert", RowPKs: []uint64{42}},
	}))
	require.Equal(t, []automationNotification{
		{BaseID: "base", RuleID: "a", Event: "update", RowPKs: want},
		{BaseID: "base", RuleID: "a", Event: "update", RowPKs: []string{"200"}},
		{BaseID: "base", RuleID: "b", Event: "insert", RowPKs: []string{"42"}},
	}, published)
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
	batch := bm.AutomationBatch{BaseID: "base-a", TableID: "0001", RuleID: "rule-a", Event: "update", RowPKs: make([]uint64, 998)}
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{batch}))
	require.Len(t, published, 5)
	require.Len(t, published[4].RowPKs, 198)

	now = started.Add(30 * time.Second)
	batch.TableID, batch.RuleID, batch.Event = "0002", "rule-b", "insert"
	batch.RowPKs = []uint64{42, 7, 42}
	other := batch
	other.BaseID = "base-b"
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{batch}))
	require.Len(t, published, 6)
	require.Equal(t, []string{"42", "7"}, published[5].RowPKs)
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{other}))
	require.Len(t, published, 7)
	require.Equal(t, "base-b", published[6].BaseID)
	require.Equal(t, []string{"42", "7", "42"}, published[6].RowPKs)

	now = started.Add(time.Minute - time.Nanosecond)
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{batch}))
	require.Len(t, published, 7)
	now = started.Add(time.Minute)
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{batch}))
	require.Len(t, published, 8)
	require.Equal(t, []string{"42", "7", "42"}, published[7].RowPKs)
}

func TestAutomationWorkerPublishesUint64PrimaryKeys(t *testing.T) {
	var published []byte
	w := newAutomationWorker(time.Now, func(_ context.Context, payload []byte) error {
		published = payload
		return nil
	})
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{{
		BaseID: "base", TableID: "0001", RuleID: "rule", Event: "insert",
		RowPKs: []uint64{1<<53 + 1, math.MaxUint64, 0, 1<<53 + 1},
	}}))
	require.JSONEq(t, `{
		"base_id":"base", "table_id":"0001", "rule_id":"rule", "event":"insert",
		"row_pks":["9007199254740993","18446744073709551615","0","9007199254740993"]
	}`, string(published))
}

func TestAutomationWorkerPublishFailureDoesNotRetryOrRefund(t *testing.T) {
	now := time.Unix(1000, 0)
	attempts := 0
	w := newAutomationWorker(func() time.Time { return now }, func(_ context.Context, _ []byte) error {
		attempts++
		return errors.New("publish failed")
	})
	w.windows["base"] = automationWindow{started: now, used: automationWindowLimit - 2}
	require.NoError(t, w.handleTask(t.Context(), []bm.AutomationBatch{
		{BaseID: "base", RuleID: "failed", RowPKs: []uint64{1, 2}},
		{BaseID: "base", RuleID: "over-quota", RowPKs: []uint64{3}},
	}))
	require.Equal(t, 1, attempts)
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
