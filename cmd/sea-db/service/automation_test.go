package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/sqltxn"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestAutomationNotificationPebbleIntegration(t *testing.T) {
	const childEnv = "SEADB_TEST_AUTOMATION_PEBBLE_CHILD"
	if os.Getenv(childEnv) != "1" {
		// The Pebble backend and router's metrics loop have process-wide state.
		executable, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "-test.run=^"+t.Name()+"$", "-test.timeout=45s", "-test.v")
		tmp := t.TempDir()
		cmd.Env = append(cmd.Environ(), childEnv+"=1", "TZ=America/Sao_Paulo", "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		t.Logf("\n%s", out)
		return
	}

	option.Storage.Backend = "pebble"
	option.Storage.DataDir = t.TempDir()
	option.Testing.DisableAuthorization = true
	option.General.TransactionTimeout = 300
	option.Metrics.MetricsInterval = 5

	require.NoError(t, kv.Init())
	t.Cleanup(kv.Shutdown)
	require.NoError(t, basemanager.Init(true))
	t.Cleanup(basemanager.Shutdown)
	require.NoError(t, execute.Init(option.Storage.DataDir))
	t.Cleanup(execute.Shutdown)
	optimizer.Init(option.GetDefaultSQLOptions())

	var capture automationPebbleCapture
	previousPublisher := automationPublisher
	t.Cleanup(func() { ConfigureAutomationPublisher(previousPublisher) })
	ConfigureAutomationPublisher(capture.publish)
	sqltxn.Init()
	t.Cleanup(sqltxn.Shutdown)

	baseID := uuid.NewString()
	base, err := basemanager.CreateBase(t.Context(), baseID, nil)
	require.NoError(t, err)
	t.Cleanup(base.Close)
	tableID, err := base.CreateTableWithColumns("notify_rows", nil, []*sqltypes.Column{
		{Name: "phase", Type: "text"},
		{Name: "marker", Type: "text"},
		{Name: "event_time", Type: "datetime"},
	})
	require.NoError(t, err)
	table, err := base.GetTableByID(tableID, true, nil)
	require.NoError(t, err)

	router := NewHTTPRouter()
	basePath := "/api/v1/" + baseID
	rulesPath := basePath + "/automation-rules"
	listPath := rulesPath + "?table_id=" + tableID
	definition := basemanager.AutomationRuleDefinition{
		Name:              "Notify on done",
		Enabled:           true,
		Events:            []string{automationInsert, automationUpdate},
		FilterConjunction: "and",
		Filters: []basemanager.AutomationFilter{{
			ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`),
		}},
	}
	var rule basemanager.AutomationRule
	automationPebbleRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{TableID: tableID, AutomationRuleDefinition: definition}, &rule)
	require.NotEmpty(t, rule.RuleID)
	require.Equal(t, tableID, rule.TableID)
	require.Equal(t, definition, rule.AutomationRuleDefinition)

	var rules automationRuleListResponse
	automationPebbleRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.Equal(t, []basemanager.AutomationRule{rule}, rules.Rules)
	updatedRule := rule
	updatedRule.Name = "Updated notification name"
	automationPebbleRequest(t, router, http.MethodPut, rulesPath, updatedRule, &rule)
	require.Equal(t, updatedRule, rule)
	automationPebbleRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.Equal(t, []basemanager.AutomationRule{updatedRule}, rules.Rules)
	require.Empty(t, capture.take())

	postRows := func(t *testing.T, rows []sqltypes.Row) []uint64 {
		t.Helper()
		var response InsertRowsResponse
		automationPebbleRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{TableId: tableID, Rows: rows}, &response)
		require.Equal(t, len(rows), response.RowCount)
		require.Len(t, response.PrimaryKeys, len(rows))
		return response.PrimaryKeys
	}
	wantBatch := func(event string, pks ...uint64) []basemanager.AutomationBatch {
		return []basemanager.AutomationBatch{{BaseID: baseID, TableID: tableID, RuleID: rule.RuleID, Event: event, RowPKs: pks}}
	}
	begin := func(t *testing.T) string {
		t.Helper()
		var response beginTxnResponse
		automationPebbleRequest(t, router, http.MethodPost, basePath+"/txn/begin", nil, &response)
		require.NotEmpty(t, response.TxnId)
		t.Cleanup(func() { sqltxn.Rollback(response.TxnId) })
		return "/api/v1/" + response.TxnId + "/txn"
	}

	t.Run("rows_first_match_at_201", func(t *testing.T) {
		rows := make([]sqltypes.Row, 201)
		for i := range rows {
			rows[i] = sqltypes.Row{"phase": "pending"}
		}
		rows[200]["phase"] = "done"
		pks := postRows(t, rows)
		require.Equal(t, wantBatch(automationInsert, pks[200]), capture.take())

		var updated UpdateRowsResponse
		automationPebbleRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: pks[0], Row: sqltypes.Row{"phase": "done"}}},
		}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantBatch(automationUpdate, pks[0]), capture.take())
	})

	t.Run("explicit_insert_allocates_keys_and_publishes_on_commit", func(t *testing.T) {
		lastPK := postRows(t, []sqltypes.Row{{"phase": "pending", "marker": "sequence-baseline"}})[0]
		require.Empty(t, capture.take())
		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "INSERT INTO notify_rows (phase, marker) VALUES ('done', 'explicit-one'), ('done', 'explicit-two')")
		require.Empty(t, capture.take())
		automationPebbleRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		require.Equal(t, wantBatch(automationInsert, lastPK+1, lastPK+2), capture.take())

		rows := automationPebbleSQL(t, router, basePath+"/query", "SELECT _pk, phase FROM notify_rows WHERE marker IN ('explicit-one', 'explicit-two') ORDER BY _pk")
		require.Equal(t, []automationPebbleQueryRow{{PK: float64(lastPK + 1), Phase: "done"}, {PK: float64(lastPK + 2), Phase: "done"}}, rows)
	})

	t.Run("two_updates_match_each_write_not_final_state", func(t *testing.T) {
		pk := postRows(t, []sqltypes.Row{{"phase": "pending", "marker": "flip-state"}})[0]
		require.Empty(t, capture.take())
		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "UPDATE notify_rows SET phase = 'done' WHERE marker = 'flip-state'")
		const readRow = "SELECT _pk, phase FROM notify_rows WHERE marker = 'flip-state'"
		rows := automationPebbleSQL(t, router, txn+"/exec", readRow)
		require.Equal(t, []automationPebbleQueryRow{{PK: float64(pk), Phase: "done"}}, rows)
		require.Empty(t, capture.take())
		automationPebbleSQL(t, router, txn+"/exec", "UPDATE notify_rows SET phase = 'pending' WHERE marker = 'flip-state' AND phase = 'done'")
		require.Empty(t, capture.take())
		automationPebbleRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		require.Equal(t, wantBatch(automationUpdate, pk), capture.take())

		rows = automationPebbleSQL(t, router, basePath+"/query", readRow)
		require.Equal(t, []automationPebbleQueryRow{{PK: float64(pk), Phase: "pending"}}, rows)
	})

	t.Run("rollback_discards_matching_insert", func(t *testing.T) {
		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "INSERT INTO notify_rows (phase, marker) VALUES ('done', 'rollback-insert')")
		require.Empty(t, capture.take())
		automationPebbleRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		require.Empty(t, capture.take())
		require.Empty(t, automationPebbleSQL(t, router, basePath+"/query", "SELECT _pk FROM notify_rows WHERE marker = 'rollback-insert'"))
	})

	newRowCountTable := func(t *testing.T, name string) *basemanager.Table {
		t.Helper()
		id, err := base.CreateTableWithColumns(name, nil, []*sqltypes.Column{{Name: "phase", Type: "text"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		return table
	}
	requireCommittedRows := func(t *testing.T, table *basemanager.Table, want ...string) {
		t.Helper()
		rows := automationPebbleSQL(t, router, basePath+"/query", "SELECT phase FROM "+table.Name)
		require.Len(t, rows, len(want))
		for i, phase := range want {
			require.Equal(t, phase, rows[i].Phase)
		}
		count, err := table.RowCount()
		require.NoError(t, err)
		require.Equal(t, int64(len(want)), count)
	}

	t.Run("explicit_insert_delete_commit_keeps_row_count", func(t *testing.T) {
		table := newRowCountTable(t, "row_count_commit")
		automationPebbleSQL(t, router, basePath+"/query", "INSERT INTO row_count_commit (phase) VALUES ('original')")
		requireCommittedRows(t, table, "original")

		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "INSERT INTO row_count_commit (phase) VALUES ('replacement')")
		automationPebbleSQL(t, router, txn+"/exec", "DELETE FROM row_count_commit WHERE phase = 'original'")
		automationPebbleRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		requireCommittedRows(t, table, "replacement")
	})

	t.Run("explicit_delete_rollback_keeps_row_count", func(t *testing.T) {
		table := newRowCountTable(t, "row_count_rollback")
		automationPebbleSQL(t, router, basePath+"/query", "INSERT INTO row_count_rollback (phase) VALUES ('original')")
		requireCommittedRows(t, table, "original")

		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "DELETE FROM row_count_rollback WHERE phase = 'original'")
		require.Empty(t, automationPebbleSQL(t, router, txn+"/exec", "SELECT phase FROM row_count_rollback"))
		automationPebbleRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		requireCommittedRows(t, table, "original")
	})

	t.Run("explicit_insert_delete_commit_from_empty", func(t *testing.T) {
		table := newRowCountTable(t, "row_count_empty")
		requireCommittedRows(t, table)

		txn := begin(t)
		automationPebbleSQL(t, router, txn+"/exec", "INSERT INTO row_count_empty (phase) VALUES ('transient')")
		automationPebbleSQL(t, router, txn+"/exec", "DELETE FROM row_count_empty WHERE phase = 'transient'")
		automationPebbleRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		requireCommittedRows(t, table)
	})

	var deleted struct {
		Success bool `json:"success"`
	}
	automationPebbleRequest(t, router, http.MethodDelete, rulesPath, map[string]string{"table_id": tableID, "rule_id": rule.RuleID}, &deleted)
	require.True(t, deleted.Success)
	automationPebbleRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.NotNil(t, rules.Rules)
	require.Empty(t, rules.Rules)

	t.Run("exact_date_across_skipped_midnight", func(t *testing.T) {
		request := basemanager.AutomationRule{TableID: tableID, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
			Name:              "Notify on local date",
			Enabled:           true,
			Events:            []string{automationInsert, automationUpdate},
			FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{
				ColumnKey: table.ColumnsByName["event_time"].Key, FilterPredicate: "is", FilterTermModifier: "exact_date",
				FilterTerm: json.RawMessage(`"2018-11-03"`),
			}},
		}}
		automationPebbleRequest(t, router, http.MethodPost, rulesPath, request, &rule)
		require.NotEmpty(t, rule.RuleID)
		request.RuleID = rule.RuleID
		require.Equal(t, request, rule)
		automationPebbleRequest(t, router, http.MethodGet, listPath, nil, &rules)
		require.Equal(t, []basemanager.AutomationRule{request}, rules.Rules)

		pks := postRows(t, []sqltypes.Row{
			{"event_time": "2018-11-03T02:59:59Z"},
			{"event_time": "2018-11-03T03:00:00Z"},
			{"event_time": "2018-11-04T02:59:59Z"},
			{"event_time": "2018-11-04T03:00:00Z"},
			{"event_time": "2018-11-05T01:59:59Z"},
			{"event_time": "2018-11-05T02:00:00Z"},
			{"event_time": nil},
		})
		require.Equal(t, wantBatch(automationInsert, pks[1], pks[2]), capture.take())

		request.Filters[0].FilterTerm = json.RawMessage(`"2018-11-04"`)
		automationPebbleRequest(t, router, http.MethodPut, rulesPath, request, &rule)
		require.Equal(t, request, rule)
		automationPebbleRequest(t, router, http.MethodGet, listPath, nil, &rules)
		require.Equal(t, []basemanager.AutomationRule{request}, rules.Rules)

		request.Filters[0].FilterTerm = json.RawMessage(`"2018-11-31"`)
		for _, method := range []string{http.MethodPost, http.MethodPut} {
			w := automationPebbleResponse(t, router, method, rulesPath, request)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", method, w.Body.String())
			require.Contains(t, w.Body.String(), "filter_term must be a date in YYYY-MM-DD format")
		}

		updates := make([]UpdatedRow, 0, len(pks))
		for _, pk := range pks {
			updates = append(updates, UpdatedRow{PrimaryKey: pk, Row: sqltypes.Row{"marker": "updated"}})
		}
		var updated UpdateRowsResponse
		automationPebbleRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{TableId: tableID, Updates: updates}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantBatch(automationUpdate, pks[3], pks[4]), capture.take())
	})
}

type automationPebbleCapture struct {
	mu      sync.Mutex
	batches []basemanager.AutomationBatch
}

func (c *automationPebbleCapture) publish(batches []basemanager.AutomationBatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batches = append(c.batches, batches...)
}

func (c *automationPebbleCapture) take() []basemanager.AutomationBatch {
	c.mu.Lock()
	defer c.mu.Unlock()
	batches := c.batches
	c.batches = nil
	return batches
}

type automationPebbleQueryRow struct {
	PK    float64 `json:"_pk"`
	Phase string  `json:"phase"`
}

func automationPebbleSQL(t *testing.T, router http.Handler, path, sql string) []automationPebbleQueryRow {
	t.Helper()
	var response struct {
		Success bool                       `json:"success"`
		Results []automationPebbleQueryRow `json:"results"`
	}
	automationPebbleRequest(t, router, http.MethodPost, path, map[string]any{"sql": sql, "convert_keys": true}, &response)
	require.True(t, response.Success, "%s", sql)
	return response.Results
}

func automationPebbleRequest(t *testing.T, router http.Handler, method, path string, body, result any) {
	t.Helper()
	w := automationPebbleResponse(t, router, method, path, body)
	require.Equal(t, http.StatusOK, w.Code, "%s %s: %s", method, path, w.Body.String())
	if result != nil {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), result), "%s %s: %s", method, path, w.Body.String())
	}
}

func automationPebbleResponse(t *testing.T, router http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		require.NoError(t, err)
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func newAutomationObserverTable() *basemanager.Table {
	return &basemanager.Table{
		Base: &basemanager.Base{ID: "base"},
		Id:   "0001",
		ColumnsByKey: sqltypes.Columns{
			"stat": {Key: "stat", Name: "Status", Type: "text", Kind: sqltypes.KindString},
			"note": {Key: "note", Name: "Note", Type: "text", Kind: sqltypes.KindString},
		},
	}
}

func observerTestRule(id string, enabled bool, events []string, filters ...basemanager.AutomationFilter) basemanager.AutomationRule {
	if filters == nil {
		filters = []basemanager.AutomationFilter{}
	}
	return basemanager.AutomationRule{RuleID: id, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
		Enabled: enabled, Events: events, FilterConjunction: "and", Filters: filters,
	}}
}

func TestAutomationObserverLoadsApplicableRules(t *testing.T) {
	table := newAutomationObserverTable()
	insert := []string{automationInsert}
	update := []string{automationUpdate}
	both := []string{automationInsert, automationUpdate}
	statusDone := basemanager.AutomationFilter{ColumnKey: "stat", FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`)}
	noteEmpty := basemanager.AutomationFilter{ColumnKey: "note", FilterPredicate: "is_empty"}
	removed := basemanager.AutomationFilter{ColumnKey: "removed", FilterPredicate: "is_empty"}
	rules := []basemanager.AutomationRule{
		observerTestRule("insert-only", true, insert, statusDone),
		observerTestRule("invalid", true, both, removed),
		observerTestRule("update-only", true, update, noteEmpty),
		observerTestRule("disabled", false, both, removed),
		observerTestRule("both-filtered", true, both, statusDone),
		observerTestRule("unconditional", true, both),
	}
	publish := func([]basemanager.AutomationBatch) {}
	observer := compileAutomationObserver(table, rules, publish, both)
	require.NotNil(t, observer)
	require.Equal(t, []string{"stat"}, observer.RefColumns(automationInsert))
	require.Equal(t, []string{"note", "stat"}, observer.RefColumns(automationUpdate))

	row := sqltypes.Row{"stat": "done"}
	require.Equal(t, []string{"insert-only", "both-filtered", "unconditional"}, observer.Match(automationInsert, row))
	require.Equal(t, []string{"update-only", "both-filtered", "unconditional"}, observer.Match(automationUpdate, row))
	require.Empty(t, observer.Match("delete", row))

	onlyInsert := compileAutomationObserver(table, rules, publish, insert)
	require.Empty(t, onlyInsert.RefColumns(automationUpdate))
	require.Empty(t, onlyInsert.Match(automationUpdate, row))
	require.Nil(t, compileAutomationObserver(table, rules, publish, []string{"delete"}))
}

type automationObserverReadRow struct {
	sqltypes.Row
	requested [][]string
}

func (r *automationObserverReadRow) GetColumns(keys []string) ([]any, error) {
	r.requested = append(r.requested, keys)
	if slices.Contains(keys, "note") {
		return nil, errors.New("unreadable column")
	}
	return r.Row.GetColumns(keys)
}

func TestAutomationObserverSkipsOnlyRulesWithUnreadableColumns(t *testing.T) {
	update := []string{automationUpdate}
	rules := []basemanager.AutomationRule{
		observerTestRule("would-match-null", true, update, basemanager.AutomationFilter{ColumnKey: "note", FilterPredicate: "is_empty"}),
		observerTestRule("value-matches", true, update, basemanager.AutomationFilter{ColumnKey: "stat", FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`)}),
		observerTestRule("unconditional", true, update),
	}
	observer := compileAutomationObserver(newAutomationObserverTable(), rules, func([]basemanager.AutomationBatch) {}, update)
	row := &automationObserverReadRow{Row: sqltypes.Row{"stat": "done"}}
	require.Equal(t, []string{"would-match-null", "value-matches", "unconditional"}, observer.Match(automationUpdate, row.Row))
	require.Equal(t, []string{"value-matches", "unconditional"}, observer.Match(automationUpdate, row))
	require.Equal(t, [][]string{{"note"}, {"stat"}, nil}, row.requested)
}

func TestAutomationObserverWithoutPublisherKeepsContext(t *testing.T) {
	ctx := context.Background()
	// A disabled publisher must skip table checks and never attempt a snapshot.
	require.True(t, ctx == withAutomationObserver(ctx, nil, automationInsert))
	planContext, bind := prepareSQLAutomationObserver(ctx, nil, automationInsert)
	require.True(t, ctx == planContext)
	require.Nil(t, bind)
}

func TestAutomationObserverSkipsMetabase(t *testing.T) {
	ctx := context.Background()
	table := &basemanager.Table{Base: &basemanager.Base{ID: utils.MetabaseUUID}}
	got := loadAutomationObserver(ctx, table, func([]basemanager.AutomationBatch) {}, automationInsert)
	require.True(t, ctx == got)
}

const testAutomationRuleID = "b6e82a1c-fc36-4d7f-b724-f55150221f0e"

func TestAutomationRuleRoutesRequireBaseAuth(t *testing.T) {
	const childEnv = "SEADB_TEST_AUTOMATION_RULE_AUTH_CHILD"
	if os.Getenv(childEnv) != "1" {
		// The router starts a process-wide metrics worker with no shutdown hook.
		executable, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "-test.run=^"+t.Name()+"$", "-test.timeout=45s", "-test.v")
		cmd.Env = append(cmd.Environ(), childEnv+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}

	option.Metrics.MetricsInterval = 5
	router := NewHTTPRouter()
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete} {
		for _, suffix := range []string{"", "/"} {
			req := httptest.NewRequest(method, "/api/v1/"+testAutomationRuleID+"/automation-rules"+suffix, nil)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, http.StatusForbidden, w.Code)
			require.JSONEq(t, `{"error_message":"permission denied"}`, w.Body.String())
		}
	}
}

func TestAutomationRuleRequestValidation(t *testing.T) {
	for _, tc := range []struct {
		name, method, query, body, wantError string
	}{
		{name: "missing selector", method: http.MethodGet, wantError: "exactly one"},
		{name: "both query selectors", method: http.MethodGet, query: "?table_id=0001&table_name=Issues", wantError: "exactly one"},
		{name: "duplicate selector", method: http.MethodGet, query: "?table_id=a&table_id=b", wantError: "cannot be repeated"},
		{name: "empty selector", method: http.MethodGet, query: "?table_name=", wantError: "invalid table_name"},
		{name: "invalid encoding", method: http.MethodGet, query: "?table_id=%", wantError: "invalid query parameters"},
		{name: "both body selectors", method: http.MethodDelete, body: `{"table_id":"0001","table_name":"Issues"}`, wantError: "exactly one"},
		{name: "present but null selector", method: http.MethodDelete, body: `{"table_id":null,"table_name":"Issues"}`, wantError: "invalid table_id"},
		{name: "invalid rule ID", method: http.MethodDelete, body: `{"table_id":"0001","rule_id":"invalid"}`, wantError: "invalid rule_id"},
		{name: "no rule ID", method: http.MethodPut, body: `{"table_id":"0001","name":"rule","enabled":false,"events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "invalid rule_id"},
		{name: "enabled omitted", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "enabled must be a boolean"},
		{name: "null enabled", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":null,"events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "enabled must be a boolean"},
		{name: "string enabled", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":"false","events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "invalid automation rule request JSON"},
		{name: "missing filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and"}`, wantError: "filters must be an array"},
		{name: "null filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":null}`, wantError: "filters must be an array"},
		{name: "map filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":{}}`, wantError: "invalid automation rule request JSON"},
		{name: "duplicate event", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert","insert"],"filter_conjunction":"and","filters":[]}`, wantError: "duplicate event"},
		{name: "unknown event", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["delete"],"filter_conjunction":"and","filters":[]}`, wantError: "invalid event"},
		{name: "empty events", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":[],"filter_conjunction":"and","filters":[]}`, wantError: "events must not be empty"},
		{name: "invalid conjunction", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"xor","filters":[]}`, wantError: "filter_conjunction"},
		{name: "missing name", method: http.MethodPost, body: `{"table_id":"0001","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "name must not be empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(tc.method, "/automation-rules"+tc.query, strings.NewReader(tc.body))
			_, _, _, err := readAutomationRuleRequest(request)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestAutomationRuleAPIResponses(t *testing.T) {
	for _, tc := range []struct {
		method, query, request, response string
	}{
		{http.MethodGet, "?table_name=Issues", "", `{"rules":[]}`},
		{http.MethodPost, "", `{"table_id":"0001","name":"notify","enabled":false,"events":["insert"],"filter_conjunction":"and","filters":[]}`, `{"table_id":"0001","rule_id":"` + testAutomationRuleID + `","name":"notify","enabled":false,"events":["insert"],"filter_conjunction":"and","filters":[]}`},
		{http.MethodPut, "", `{"table_name":"Issues","rule_id":"` + testAutomationRuleID + `","name":"updated","enabled":true,"events":["update"],"filter_conjunction":"or","filters":[]}`, `{"table_id":"0001","rule_id":"` + testAutomationRuleID + `","name":"updated","enabled":true,"events":["update"],"filter_conjunction":"or","filters":[]}`},
		{http.MethodDelete, "", `{"table_id":"0001","rule_id":"` + testAutomationRuleID + `"}`, `{"success":true}`},
	} {
		t.Run(tc.method, func(t *testing.T) {
			// The HTTP callback resolves selectors before dispatching to the rule store.
			table := &basemanager.Table{Id: "0001", Name: "Issues", TemplateBaseID: "template", TemplateTableID: "T1"}
			request := httptest.NewRequest(tc.method, "/automation-rules"+tc.query, strings.NewReader(tc.request))
			tableID, tableName, req, err := readAutomationRuleRequest(request)
			require.NoError(t, err)
			if tableID != "" {
				require.Equal(t, table.Id, tableID)
			} else {
				require.Equal(t, table.Name, tableName)
			}
			user := &utils.UserInfo{IsJWTAuth: true, Tables: []string{"Issues"}, Permissions: []string{utils.PermAll}}
			store := &testAutomationRuleStore{}
			w := httptest.NewRecorder()
			require.Nil(t, serveAutomationRuleRequest(w, tc.method, user, table, req, store))
			require.Equal(t, http.StatusOK, w.Code)
			require.Equal(t, tc.method, store.method)
			require.Equal(t, table.Id, store.tableID)
			if tc.method == http.MethodPut || tc.method == http.MethodDelete {
				require.Equal(t, testAutomationRuleID, store.ruleID)
			}
			require.JSONEq(t, tc.response, w.Body.String())
		})
	}
}

func TestAutomationRuleAPIErrors(t *testing.T) {
	table := &basemanager.Table{Id: "0001", Name: "Issues"}
	for _, user := range []*utils.UserInfo{
		{IsJWTAuth: true, Tables: []string{"Issues"}, Permissions: []string{utils.PermRW}},
		{IsJWTAuth: true, Tables: []string{"Other"}, Permissions: []string{utils.PermAll}},
	} {
		store := &testAutomationRuleStore{}
		appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodGet, user, table, automationRuleRequest{}, store)
		require.NotNil(t, appErr)
		require.Equal(t, http.StatusForbidden, appErr.Code)
		require.Empty(t, store.method)
	}

	store := &testAutomationRuleStore{}
	req := automationRuleRequest{AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
		FilterConjunction: "and", Filters: []basemanager.AutomationFilter{{ColumnKey: "gone", FilterPredicate: "is_empty"}},
	}}
	appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPost, &utils.UserInfo{}, table, req, store)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusBadRequest, appErr.Code)
	require.Empty(t, store.method)

	for _, storageErr := range []error{basemanager.ErrTableNotExist, basemanager.ErrAutomationRuleNotExist} {
		store := &testAutomationRuleStore{err: storageErr}
		appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodDelete, &utils.UserInfo{}, table, automationRuleRequest{RuleID: testAutomationRuleID}, store)
		require.NotNil(t, appErr)
		require.Equal(t, http.StatusNotFound, appErr.Code)
	}

	request := httptest.NewRequest(http.MethodGet, "/automation-rules?table_id=0001", nil)
	request = mux.SetURLVars(request, map[string]string{"dtable-uuid": utils.MetabaseUUID})
	appErr = automationRulesCB(httptest.NewRecorder(), request)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusForbidden, appErr.Code)
}

type testAutomationRuleStore struct {
	method, tableID, ruleID string
	err                     error
}

func (store *testAutomationRuleStore) CreateAutomationRule(tableID string, definition basemanager.AutomationRuleDefinition) (basemanager.AutomationRule, error) {
	store.method, store.tableID = http.MethodPost, tableID
	return basemanager.AutomationRule{TableID: tableID, RuleID: testAutomationRuleID, AutomationRuleDefinition: definition}, store.err
}

func (store *testAutomationRuleStore) ReadAutomationRuleSnapshot(tableID string) ([]basemanager.AutomationRule, error) {
	store.method, store.tableID = http.MethodGet, tableID
	return []basemanager.AutomationRule{}, store.err
}

func (store *testAutomationRuleStore) UpdateAutomationRule(tableID, ruleID string, definition basemanager.AutomationRuleDefinition) (basemanager.AutomationRule, error) {
	store.method, store.tableID, store.ruleID = http.MethodPut, tableID, ruleID
	return basemanager.AutomationRule{TableID: tableID, RuleID: ruleID, AutomationRuleDefinition: definition}, store.err
}

func (store *testAutomationRuleStore) DeleteAutomationRule(tableID, ruleID string) error {
	store.method, store.tableID, store.ruleID = http.MethodDelete, tableID, ruleID
	return store.err
}

func TestTxnBaseAccessDeniesCrossBaseBeforeOperation(t *testing.T) {
	const txnBase = "target-base"
	owners := map[string]string{"caller-base": "caller", txnBase: "other-owner"}
	user := &utils.UserInfo{UserName: owners["caller-base"], BaseID: "caller-base"}
	ctx := context.WithValue(context.Background(), utils.UserInfoKey, user)
	calls := 0
	check := func(_ context.Context, baseID string, verifiedUser *utils.UserInfo) error {
		calls++
		require.Equal(t, txnBase, baseID)
		require.Same(t, user, verifiedUser)
		if owners[baseID] != verifiedUser.UserName {
			return errors.New("base access denied")
		}
		return nil
	}

	appErr := withTxnBaseAccess(ctx, txnBase, check, func() *appError {
		t.Fatal("an unauthorized transaction operation ran")
		return nil
	})
	require.Equal(t, 1, calls)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusForbidden, appErr.Code)
	require.Equal(t, "permission denied", appErr.Message)
}

func TestTxnBaseAccessAllowsDBAdmin(t *testing.T) {
	user := &utils.UserInfo{UserName: "admin", IsDBAdmin: true}
	ctx := context.WithValue(context.Background(), utils.UserInfoKey, user)
	ran := false
	appErr := withTxnBaseAccess(ctx, "target-base", auth.CheckBaseAccess, func() *appError {
		ran = true
		return nil
	})
	require.Nil(t, appErr)
	require.True(t, ran)
}
