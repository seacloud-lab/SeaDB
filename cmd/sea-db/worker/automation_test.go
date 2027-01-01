package worker

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"testing"
	"time"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/stretchr/testify/require"
)

func startTestAutomationWorker(t *testing.T, password string) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	previous := *option.Redis
	t.Cleanup(func() {
		stopAutomationWorker()
		*option.Redis = previous
		listener.Close()
	})
	option.Redis.Host, option.Redis.Port, err = net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	option.Redis.Password = password
	startAutomationWorker()
	return listener
}

func acceptAutomationClient(t *testing.T, listener *net.TCPListener) net.Conn {
	t.Helper()
	require.NoError(t, listener.SetDeadline(time.Now().Add(5*time.Second)))
	peer, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { peer.Close() })
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	return peer
}

func expectAutomationPublish(t *testing.T, peer net.Conn, payload string) {
	t.Helper()
	command := fmt.Sprintf("*3\r\n$7\r\npublish\r\n$31\r\nseadb:automation-rule-triggered\r\n$%d\r\n%s\r\n", len(payload), payload)
	require.NoError(t, readAutomationRequest(peer, command))
}

func waitForAutomationReply(t *testing.T) {
	t.Helper()
	// Wait for the client to consume the final reply before cleanup closes the peer.
	client := activeAutomationWorker.Load().client
	require.Eventually(t, func() bool {
		return client.PoolStats().IdleConns == 1
	}, 5*time.Second, time.Millisecond)
}

func TestAutomationWorkerQueueAndShutdown(t *testing.T) {
	listener := startTestAutomationWorker(t, "")
	w := activeAutomationWorker.Load()
	task := &bm.AutomationTask{
		BaseID: "base", TableID: "0001",
		Triggers: []bm.AutomationTrigger{{RuleID: "rule", Event: "insert", RowPKs: []uint64{42}}},
	}
	AddAutomationTask(task)
	peer := acceptAutomationClient(t, listener)
	expectAutomationPublish(t, peer, `{"base_id":"base","table_id":"0001","rule_id":"rule","event":"insert","row_pks":["42"]}`)

	// Hold the reply so the only worker stays busy while the queue fills.
	for range 256 {
		require.NoError(t, w.pool.Enqueue(task))
	}
	require.ErrorIs(t, w.pool.Enqueue(task), worker_pool.ErrQueueOverflow)
	stopAutomationWorker()
	require.Nil(t, activeAutomationWorker.Load())
	_, err := peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

func TestAutomationWorkerPublishesEachGroup(t *testing.T) {
	listener := startTestAutomationWorker(t, "")
	w := activeAutomationWorker.Load()
	w.windows["base"] = automationWindow{started: time.Now(), used: 798}
	pks := make([]uint64, 200)
	want := make([]string, len(pks))
	for i := range pks {
		pks[i] = uint64(i + 1)
		want[i] = fmt.Sprint(i + 1)
	}
	AddAutomationTask(&bm.AutomationTask{
		BaseID: "base", TableID: "0001",
		Triggers: []bm.AutomationTrigger{
			{RuleID: "a", Event: "update", RowPKs: pks},
			{RuleID: "b", Event: "update", RowPKs: []uint64{42, 7, 42}},
			{RuleID: "c", Event: "update", RowPKs: []uint64{10}},
		},
	})
	AddAutomationTask(&bm.AutomationTask{
		BaseID: "other", TableID: "0002",
		Triggers: []bm.AutomationTrigger{{RuleID: "d", Event: "insert", RowPKs: []uint64{42}}},
	})

	peer := acceptAutomationClient(t, listener)
	ids, err := json.Marshal(want)
	require.NoError(t, err)
	for _, payload := range []string{
		fmt.Sprintf(`{"base_id":"base","table_id":"0001","rule_id":"a","event":"update","row_pks":%s}`, ids),
		`{"base_id":"base","table_id":"0001","rule_id":"b","event":"update","row_pks":["42","7"]}`,
		`{"base_id":"other","table_id":"0002","rule_id":"d","event":"insert","row_pks":["42"]}`,
	} {
		expectAutomationPublish(t, peer, payload)
		_, err = io.WriteString(peer, ":1\r\n")
		require.NoError(t, err)
	}
	waitForAutomationReply(t)
}

func TestAutomationWorkerPerBaseQuota(t *testing.T) {
	start := time.Unix(1000, 0)
	w := automationWorker{windows: make(map[string]automationWindow)}
	for range 4 {
		require.Equal(t, 200, w.reserve("a", 200, start))
	}
	require.Equal(t, 198, w.reserve("a", 198, start))
	require.Equal(t, 2, w.reserve("a", 3, start.Add(30*time.Second)))
	require.Equal(t, 3, w.reserve("b", 3, start.Add(30*time.Second)))
	require.Zero(t, w.reserve("a", 3, start.Add(time.Minute-time.Nanosecond)))
	require.Equal(t, 3, w.reserve("a", 3, start.Add(time.Minute)))
	require.Equal(t, 3, w.windows["b"].used)
	require.Equal(t, 1, w.reserve("a", 1, start.Add(2*time.Minute)))
	require.NotContains(t, w.windows, "b")
}

func TestAutomationWorkerPublishesUint64PrimaryKeys(t *testing.T) {
	listener := startTestAutomationWorker(t, "secret")
	AddAutomationTask(&bm.AutomationTask{
		BaseID: "base", TableID: "0001",
		Triggers: []bm.AutomationTrigger{{
			RuleID: "rule", Event: "insert", RowPKs: []uint64{1<<53 + 1, math.MaxUint64, 0, 1<<53 + 1},
		}},
	})
	peer := acceptAutomationClient(t, listener)
	require.NoError(t, readAutomationRequest(peer, "*2\r\n$4\r\nauth\r\n$6\r\nsecret\r\n"))
	_, err := io.WriteString(peer, "+OK\r\n")
	require.NoError(t, err)
	expectAutomationPublish(t, peer, `{"base_id":"base","table_id":"0001","rule_id":"rule","event":"insert","row_pks":["9007199254740993","18446744073709551615","0","9007199254740993"]}`)
	_, err = io.WriteString(peer, ":0\r\n")
	require.NoError(t, err)
	waitForAutomationReply(t)
}

func TestAutomationWorkerPublishFailureDoesNotRetryOrRefund(t *testing.T) {
	listener := startTestAutomationWorker(t, "")
	w := activeAutomationWorker.Load()
	w.windows["base"] = automationWindow{started: time.Now(), used: automationWindowLimit - 2}
	AddAutomationTask(&bm.AutomationTask{
		BaseID: "base", TableID: "0001",
		Triggers: []bm.AutomationTrigger{
			{RuleID: "failed", Event: "insert", RowPKs: []uint64{1, 2}},
			{RuleID: "over-quota", Event: "insert", RowPKs: []uint64{3}},
		},
	})
	peer := acceptAutomationClient(t, listener)
	expectAutomationPublish(t, peer, `{"base_id":"base","table_id":"0001","rule_id":"failed","event":"insert","row_pks":["1","2"]}`)
	require.NoError(t, peer.Close())

	// The next command must be for the other base, even after a lost reply.
	AddAutomationTask(&bm.AutomationTask{
		BaseID: "other", TableID: "0002",
		Triggers: []bm.AutomationTrigger{{RuleID: "next", Event: "insert", RowPKs: []uint64{4}}},
	})
	peer = acceptAutomationClient(t, listener)
	expectAutomationPublish(t, peer, `{"base_id":"other","table_id":"0002","rule_id":"next","event":"insert","row_pks":["4"]}`)
	_, err := io.WriteString(peer, ":1\r\n")
	require.NoError(t, err)
	waitForAutomationReply(t)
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
