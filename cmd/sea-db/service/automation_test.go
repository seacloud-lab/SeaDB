package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
	_ "time/tzdata"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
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
	capture := initAutomationIntegration(t)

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
	definition := basemanager.AutomationRule{
		TableID:           tableID,
		Name:              "Notify on done",
		Enabled:           true,
		Events:            []string{"insert", "update"},
		FilterConjunction: "and",
		Filters: []basemanager.AutomationFilter{{
			ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`),
		}},
	}
	var rule basemanager.AutomationRule
	automationTestRequest(t, router, http.MethodPost, rulesPath, definition, &rule)
	require.NotEmpty(t, rule.RuleID)
	require.Equal(t, tableID, rule.TableID)
	definition.RuleID = rule.RuleID
	require.Equal(t, definition, rule)

	var rules automationRuleListResponse
	automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.Equal(t, []basemanager.AutomationRule{rule}, rules.Rules)
	updatedRule := rule
	updatedRule.Name = "Updated notification name"
	automationTestRequest(t, router, http.MethodPut, rulesPath, updatedRule, &rule)
	require.Equal(t, updatedRule, rule)
	automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.Equal(t, []basemanager.AutomationRule{updatedRule}, rules.Rules)
	require.Empty(t, capture.take())

	t.Run("rule_table_scope", func(t *testing.T) {
		otherID, err := base.CreateTableWithColumns("other_rows", nil, []*sqltypes.Column{{Name: "note", Type: "text"}})
		require.NoError(t, err)
		var otherRules automationRuleListResponse
		automationTestRequest(t, router, http.MethodGet, rulesPath+"?table_name=other_rows", nil, &otherRules)
		require.NotNil(t, otherRules.Rules)
		require.Empty(t, otherRules.Rules)

		other := rule
		other.TableID = otherID
		other.Filters = []basemanager.AutomationFilter{}
		for _, method := range []string{http.MethodPut, http.MethodDelete} {
			w := automationTestResponse(t, router, method, rulesPath, other)
			require.Equal(t, http.StatusNotFound, w.Code, "%s", w.Body.String())
			for _, id := range []string{"", "invalid"} {
				invalid := other
				invalid.RuleID = id
				w = automationTestResponse(t, router, method, rulesPath, invalid)
				require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
				require.Contains(t, w.Body.String(), "invalid rule_id")
			}
		}
		automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
		require.Equal(t, []basemanager.AutomationRule{rule}, rules.Rules)
		updated := fmt.Sprintf(`{"table_name":"notify_rows","rule_id":%q,"name":"other","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":[]}`, rule.RuleID)
		var result basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPut, rulesPath, []byte(updated), &result)
		require.Equal(t, tableID, result.TableID)
		require.Equal(t, rule.RuleID, result.RuleID)
		automationTestRequest(t, router, http.MethodPut, rulesPath, rule, nil)
	})

	t.Run("rule_permissions", func(t *testing.T) {
		for _, tc := range []struct {
			table, permission string
			allowed           bool
		}{
			{table.Name, utils.PermRW, false},
			{"other_rows", utils.PermAll, false},
			{table.Name, utils.PermAll, true},
		} {
			user := &utils.UserInfo{IsJWTAuth: true, Tables: []string{tc.table}, Permissions: []string{tc.permission}}
			req := httptest.NewRequestWithContext(context.WithValue(t.Context(), utils.UserInfoKey, user), http.MethodGet, listPath, nil)
			req = mux.SetURLVars(req, map[string]string{"dtable-uuid": baseID})
			appErr := automationRulesCB(httptest.NewRecorder(), req)
			if tc.allowed {
				require.Nil(t, appErr)
			} else {
				require.NotNil(t, appErr)
				require.Equal(t, http.StatusForbidden, appErr.Code)
			}
		}
	})

	t.Run("rule_value_limit", func(t *testing.T) {
		oversized := rule
		oversized.Name = strings.Repeat("x", 100_000)
		for _, method := range []string{http.MethodPost, http.MethodPut} {
			w := automationTestResponse(t, router, method, rulesPath, oversized)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
			require.Contains(t, w.Body.String(), "100000 byte value limit")
		}
	})

	postRows := func(t *testing.T, rows []sqltypes.Row) []uint64 {
		t.Helper()
		var response InsertRowsResponse
		automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{TableId: tableID, Rows: rows}, &response)
		require.Equal(t, len(rows), response.RowCount)
		require.Len(t, response.PrimaryKeys, len(rows))
		return response.PrimaryKeys
	}
	wantTrigger := func(event string, pks ...uint64) []basemanager.AutomationTrigger {
		return []basemanager.AutomationTrigger{{RuleID: rule.RuleID, Event: event, RowPKs: pks}}
	}
	t.Run("first_match_after_candidate_limit", func(t *testing.T) {
		rows := make([]sqltypes.Row, 201)
		for i := range rows {
			rows[i] = sqltypes.Row{"phase": "pending"}
		}
		rows[200]["phase"] = "done"
		pks := postRows(t, rows)
		require.Zero(t, capture.tasks)

		var updated UpdateRowsResponse
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: pks[0], Row: sqltypes.Row{"phase": "done"}}},
		}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantTrigger("update", pks[0]), capture.take())
	})

	t.Run("write_and_rule_snapshot", func(t *testing.T) {
		pk := postRows(t, []sqltypes.Row{{"phase": "pending"}})[0]
		require.Zero(t, capture.tasks)
		_, replacement := prepareAutomationTask(t.Context(), table, nil, "replace")
		require.NotNil(t, replacement)
		require.Len(t, replacement.Triggers, 2)
		require.Equal(t, "insert", replacement.Triggers[0].Event)
		require.Equal(t, "update", replacement.Triggers[1].Event)
		ctx, task := prepareAutomationTask(t.Context(), table, nil, "update")
		require.NotNil(t, task)
		require.Len(t, task.Triggers, 1)
		require.Equal(t, "update", task.Triggers[0].Event)
		disabled := rule
		disabled.Enabled = false
		automationTestRequest(t, router, http.MethodPut, rulesPath, disabled, nil)
		t.Cleanup(func() { automationTestRequest(t, router, http.MethodPut, rulesPath, rule, nil) })

		phase, marker := table.ColumnsByName["phase"].Key, table.ColumnsByName["marker"].Key
		require.NoError(t, table.Update(ctx, []basemanager.UpdatedRow{
			{PKey: pk, UpdatedValues: sqltypes.Row{phase: "done"}},
			{PKey: pk, UpdatedValues: sqltypes.Row{marker: "comment"}},
		}, nil))
		enqueueAutomationTask(task)
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: pk, Row: sqltypes.Row{"phase": "pending"}}},
		}, nil)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("update", pk, pk), capture.take())
	})

	t.Run("column_keys", func(t *testing.T) {
		marker := table.ColumnsByName["marker"].Key
		for _, keys := range [][]string{{"missing"}, {"_pk"}, {marker, marker}} {
			invalid := rule
			invalid.ColumnKeys = keys
			for _, method := range []string{http.MethodPost, http.MethodPut} {
				w := automationTestResponse(t, router, method, rulesPath, invalid)
				require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
				require.Contains(t, w.Body.String(), "column_keys")
			}
		}
		watched := rule
		watched.ColumnKeys = []string{marker, table.ColumnsByName["event_time"].Key}
		var saved basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPut, rulesPath, watched, &saved)
		require.Equal(t, watched, saved)
		automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
		require.Equal(t, []basemanager.AutomationRule{watched}, rules.Rules)

		pks := postRows(t, []sqltypes.Row{
			{"phase": "done", "marker": "clear"},
			{"phase": "pending"},
			{"phase": "done", "marker": "same"},
			{"phase": "pending"},
			{"phase": "done"},
			{"phase": "done"},
		})
		require.Equal(t, wantTrigger("insert", pks[0], pks[2], pks[4], pks[5]), capture.take())
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{
				{PrimaryKey: pks[0], Row: sqltypes.Row{"marker": nil}},
				{PrimaryKey: pks[1], Row: sqltypes.Row{"phase": "done"}},
				{PrimaryKey: pks[2], Row: sqltypes.Row{"marker": "same"}},
				{PrimaryKey: pks[3], Row: sqltypes.Row{"marker": "filtered"}},
				{PrimaryKey: pks[4], Row: sqltypes.Row{"marker": "new"}},
				{PrimaryKey: pks[5], Row: sqltypes.Row{"event_time": "2021-01-01T00:00:00Z"}},
			},
		}, nil)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("update", pks[0], pks[2], pks[4], pks[5]), capture.take())

		queryPath := basePath + "/query"
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET phase = 'done' WHERE marker = 'filtered'")
		require.Empty(t, capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = 'new' WHERE marker = 'new'")
		require.Equal(t, wantTrigger("update", pks[4]), capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = NULL WHERE marker = 'new'")
		require.Equal(t, wantTrigger("update", pks[4]), capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = 'x' WHERE marker = 'missing'")
		require.Zero(t, capture.tasks)
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: 999999, Row: sqltypes.Row{"marker": "missing"}}},
		}, nil)
		require.Zero(t, capture.tasks)
	})

	t.Run("one_task_per_api_write", func(t *testing.T) {
		rows := make([]sqltypes.Row, 201)
		for i := range rows {
			rows[i] = sqltypes.Row{"phase": "done"}
		}
		pks := postRows(t, rows)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("insert", pks[:200]...), capture.take())
		updates := make([]UpdatedRow, len(pks))
		for i, pk := range pks {
			updates[i] = UpdatedRow{PrimaryKey: pk, Row: sqltypes.Row{"marker": "api-bulk"}}
		}
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{TableId: tableID, Updates: updates}, nil)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("update", pks[:200]...), capture.take())
		rowsAfter := automationTestSQL(t, router, basePath+"/query", "SELECT _pk FROM notify_rows WHERE marker = 'api-bulk' LIMIT 202")
		require.Len(t, rowsAfter, 201)
	})

	t.Run("one_task_per_statement", func(t *testing.T) {
		t.Cleanup(func() { capture.take() })
		queryPath := basePath + "/query"
		const row = "('done', 'sql-bulk')"
		automationTestSQL(t, router, queryPath, "INSERT INTO notify_rows (phase, marker) VALUES "+row+strings.Repeat(","+row, 200))
		rows := automationTestSQL(t, router, queryPath, "SELECT _pk FROM notify_rows WHERE marker = 'sql-bulk' ORDER BY _pk LIMIT 202")
		require.Len(t, rows, 201)
		pks := make([]uint64, len(rows))
		for i, row := range rows {
			pks[i] = uint64(row.PK)
		}
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("insert", pks[:200]...), capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = 'changed' WHERE marker = 'sql-bulk'")
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("update", pks[:200]...), capture.take())
		require.Len(t, automationTestSQL(t, router, queryPath, "SELECT _pk FROM notify_rows WHERE marker = 'changed' LIMIT 202"), 201)
	})

	t.Run("failure_does_not_enqueue_partial_write", func(t *testing.T) {
		id, err := base.CreateTableWithColumns("unique_rows", nil, []*sqltypes.Column{{Name: "code", Type: "text"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		require.NoError(t, table.CreateIndex(t.Context(), true, []string{"code"}))
		automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
			TableID: id,
			Name:    "Notify on insert", Enabled: true, Events: []string{"insert"},
			FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
		}, nil)
		rows := make([]sqltypes.Row, 51)
		for i := range rows {
			rows[i] = sqltypes.Row{"code": fmt.Sprint(i)}
		}
		rows[50]["code"] = "0"
		w := automationTestResponse(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{TableId: id, Rows: rows})
		require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
		var result InsertRowsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Len(t, result.PrimaryKeys, 50)
		require.Zero(t, capture.tasks)
	})

	t.Run("replace_distinguishes_null_from_omitted_values", func(t *testing.T) {
		const tableName = "replace_null_values"
		id, err := base.CreateTableWithColumns(tableName, nil, []*sqltypes.Column{
			{Name: "lookup_key", Type: "text"}, {Name: "phase", Type: "text"}, {Name: "marker", Type: "text"},
		})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		require.NoError(t, table.CreateIndex(t.Context(), true, []string{"lookup_key"}))
		require.NoError(t, table.CreateIndex(t.Context(), false, []string{"marker"}))

		retained := strings.Repeat("retained", 256)
		term, err := json.Marshal(retained)
		require.NoError(t, err)
		var rule basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
			TableID: id,
			Name:    "Notify on retained phase", Enabled: true, Events: []string{"update"},
			FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{
				ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: term,
			}},
		}, &rule)
		require.NotEmpty(t, rule.RuleID)

		var replacedPKs []uint64
		for _, tc := range []struct {
			name   string
			sql    string
			params []any
			row    sqltypes.Row
			phase  any
		}{
			{name: "sql_literal_null", sql: "REPLACE INTO replace_null_values (lookup_key, phase) VALUES (?, NULL)"},
			{name: "sql_bound_null", sql: "REPLACE INTO replace_null_values (lookup_key, phase) VALUES (?, ?)", params: []any{nil}},
			{name: "sql_omitted", sql: "REPLACE INTO replace_null_values (lookup_key) VALUES (?)", phase: retained},
			{name: "rows_null", row: sqltypes.Row{"phase": nil}},
			{name: "rows_omitted", row: sqltypes.Row{}, phase: retained},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var seeded InsertRowsResponse
				automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
					TableId: id, Rows: []sqltypes.Row{{"lookup_key": tc.name, "phase": retained, "marker": tc.name}},
				}, &seeded)
				require.Len(t, seeded.PrimaryKeys, 1)
				require.Empty(t, capture.take())

				if tc.sql != "" {
					automationTestRequest(t, router, http.MethodPost, basePath+"/query", QueryRequest{
						Sql: tc.sql, Params: append([]any{tc.name}, tc.params...),
					}, nil)
				} else {
					tc.row["lookup_key"] = tc.name
					automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
						TableId: id, Replace: true, Rows: []sqltypes.Row{tc.row},
					}, nil)
				}

				var response struct {
					Results []sqltypes.Row `json:"results"`
				}
				automationTestRequest(t, router, http.MethodPost, basePath+"/query", QueryRequest{
					Sql: "SELECT _pk, phase FROM replace_null_values WHERE lookup_key = ?", Params: []any{tc.name}, ConvertKeys: true,
				}, &response)
				require.Len(t, response.Results, 1)
				row := response.Results[0]
				pk, ok := row["_pk"].(float64)
				require.True(t, ok)
				require.Positive(t, pk)
				require.NotEqual(t, seeded.PrimaryKeys[0], uint64(pk))
				replacedPKs = append(replacedPKs, uint64(pk))
				require.Equal(t, sqltypes.Row{"_pk": pk, "phase": tc.phase}, row)
				if tc.phase == nil {
					require.Empty(t, capture.take())
				} else {
					require.Equal(t, []basemanager.AutomationTrigger{{
						RuleID: rule.RuleID, Event: "update", RowPKs: []uint64{uint64(pk)},
					}}, capture.take())
				}
			})
		}
		t.Run("empty_update_and_replace", func(t *testing.T) {
			watched := rule
			watched.RuleID = ""
			watched.ColumnKeys = []string{table.ColumnsByName["phase"].Key}
			automationTestRequest(t, router, http.MethodPost, rulesPath, watched, nil)

			// An empty replacement matches the existing NULL unique key.
			var seeded, replaced InsertRowsResponse
			automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
				TableId: id, Rows: []sqltypes.Row{{"phase": retained}},
			}, &seeded)
			require.Len(t, seeded.PrimaryKeys, 1)
			require.Zero(t, capture.tasks)

			checkUpdate := func(pk uint64) {
				t.Helper()
				require.Equal(t, 1, capture.tasks)
				require.Equal(t, []basemanager.AutomationTrigger{{
					RuleID: rule.RuleID, Event: "update", RowPKs: []uint64{pk},
				}}, capture.take())
			}
			automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
				TableId: id, Updates: []UpdatedRow{{PrimaryKey: seeded.PrimaryKeys[0], Row: sqltypes.Row{}}},
			}, nil)
			checkUpdate(seeded.PrimaryKeys[0])

			automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
				TableId: id, Replace: true, Rows: []sqltypes.Row{{}},
			}, &replaced)
			require.Len(t, replaced.PrimaryKeys, 1)
			require.NotEqual(t, seeded.PrimaryKeys[0], replaced.PrimaryKeys[0])
			replacedPKs = append(replacedPKs, replaced.PrimaryKeys[0])
			checkUpdate(replaced.PrimaryKeys[0])
		})
		table, err = base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		indexes := table.GetIndexes(basemanager.IndexMatchExact, table.ColumnsByName["marker"].Key)
		require.Len(t, indexes, 1)
		rtx, err := base.NewReadTx()
		require.NoError(t, err)
		defer rtx.Close()
		items := indexes[0].Scan(nil, false, rtx)
		var indexedPKs []uint64
		for item := range items.Range() {
			indexedPKs = append(indexedPKs, item.Key)
		}
		require.NoError(t, items.Error())
		require.ElementsMatch(t, replacedPKs, indexedPKs)
	})

	t.Run("repeated_updates_match_each_written_chunk", func(t *testing.T) {
		watched := rule
		watched.Events = []string{"update"}
		watched.ColumnKeys = []string{table.ColumnsByName["marker"].Key}
		watched.Filters = []basemanager.AutomationFilter{{
			ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "contains", FilterTerm: json.RawMessage(`"B"`),
		}}
		automationTestRequest(t, router, http.MethodPut, rulesPath, watched, nil)
		_, task := prepareAutomationTask(t.Context(), table, nil, "insert")
		require.Nil(t, task)
		pk := postRows(t, []sqltypes.Row{{"phase": strings.Repeat("A", 2000)}})[0]
		require.Zero(t, capture.tasks)
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{
				{PrimaryKey: pk, Row: sqltypes.Row{"phase": strings.Repeat("B", 2000)}},
				{PrimaryKey: pk, Row: sqltypes.Row{"marker": "first"}},
				{PrimaryKey: pk, Row: sqltypes.Row{"marker": "second"}},
				{PrimaryKey: pk, Row: sqltypes.Row{"phase": "pending", "marker": "third"}},
			},
		}, nil)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantTrigger("update", pk, pk), capture.take())
	})

	var deleted struct {
		Success bool `json:"success"`
	}
	automationTestRequest(t, router, http.MethodDelete, rulesPath, map[string]string{"table_id": tableID, "rule_id": rule.RuleID}, &deleted)
	require.True(t, deleted.Success)
	w := automationTestResponse(t, router, http.MethodDelete, rulesPath, rule)
	require.Equal(t, http.StatusNotFound, w.Code)
	automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.NotNil(t, rules.Rules)
	require.Empty(t, rules.Rules)

	t.Run("disable_rule_after_watched_column_deleted", func(t *testing.T) {
		id, err := base.CreateTableWithColumns("watched_rows", nil, []*sqltypes.Column{{Name: "note", Type: "text"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		key := table.ColumnsByName["note"].Key
		var rule basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
			TableID: id,
			Name:    "Watch note", Enabled: true, Events: []string{"update"}, ColumnKeys: []string{key},
			FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
		}, &rule)
		require.Equal(t, []string{key}, rule.ColumnKeys)
		require.NoError(t, table.DeleteColumn(key, ""))
		fresh, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		_, task := prepareAutomationTask(t.Context(), fresh, nil, "update")
		require.Nil(t, task)
		rule.Enabled = false
		automationTestRequest(t, router, http.MethodPut, rulesPath, rule, nil)
		invalid := rule
		invalid.ColumnKeys = []string{"missing"}
		w := automationTestResponse(t, router, http.MethodPut, rulesPath, invalid)
		require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
		require.Contains(t, w.Body.String(), "column_keys")

		// Another admin repairs the rule between validation and the disable write.
		_, err = compileAutomationRule(fresh, rule)
		require.Error(t, err)
		repaired := rule
		repaired.Enabled = true
		repaired.ColumnKeys = nil
		automationTestRequest(t, router, http.MethodPut, rulesPath, repaired, nil)
		require.ErrorIs(t, fresh.UpdateAutomationRule(rule, true), basemanager.ErrAutomationRuleConditionsChanged)
		var listed automationRuleListResponse
		automationTestRequest(t, router, http.MethodGet, rulesPath+"?table_id="+id, nil, &listed)
		require.Equal(t, []basemanager.AutomationRule{repaired}, listed.Rules)
	})

	t.Run("disable_rule_after_filter_column_deleted", func(t *testing.T) {
		tableID, err := base.CreateTableWithColumns("disable_rule", nil, []*sqltypes.Column{{Name: "note", Type: "text"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(tableID, true, nil)
		require.NoError(t, err)
		columnKey := table.ColumnsByName["note"].Key
		name := "Notify on note"
		ruleBody := func(ruleID string, enabled bool, term string) []byte {
			return fmt.Appendf(nil, `{"table_id":%q,"rule_id":%q,"name":%q,"enabled":%t,"events":["insert"],"filter_conjunction":"and","filters":[{"column_key":%q,"filter_predicate":"contains","filter_term":%q}]}`, tableID, ruleID, name, enabled, columnKey, term)
		}
		encodedSize := func(definition basemanager.AutomationRule) int {
			t.Helper()
			definition.RuleID = ""
			encoded, err := json.Marshal(definition)
			require.NoError(t, err)
			return len(encoded)
		}

		const enabledSize = 99_999
		const staleTerm, currentTerm = "x<y", "x<z"
		var definition basemanager.AutomationRule
		require.NoError(t, json.Unmarshal(ruleBody("", true, staleTerm), &definition))
		name += strings.Repeat("x", enabledSize-encodedSize(definition))

		var rule basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPost, rulesPath, ruleBody("", true, staleTerm), &rule)
		require.NotEmpty(t, rule.RuleID)
		require.Equal(t, enabledSize, encodedSize(rule))
		var current basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPut, rulesPath, ruleBody(rule.RuleID, true, currentTerm), &current)
		require.Equal(t, enabledSize, encodedSize(current))
		require.NoError(t, table.DeleteColumn(columnKey, ""))

		var disabled basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPut, rulesPath, ruleBody(rule.RuleID, false, currentTerm), &disabled)
		current.Enabled = false
		require.Equal(t, current, disabled)
		require.Len(t, disabled.Filters, 1)
		require.Equal(t, json.RawMessage(`"x\u003cz"`), disabled.Filters[0].FilterTerm)

		for _, body := range [][]byte{ruleBody(rule.RuleID, true, currentTerm), ruleBody(rule.RuleID, false, staleTerm)} {
			w := automationTestResponse(t, router, http.MethodPut, rulesPath, body)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
			require.Contains(t, w.Body.String(), "invalid column_key")
		}

		var listed automationRuleListResponse
		automationTestRequest(t, router, http.MethodGet, rulesPath+"?table_id="+tableID, nil, &listed)
		require.Equal(t, []basemanager.AutomationRule{disabled}, listed.Rules)
		require.Equal(t, 100_000, encodedSize(listed.Rules[0]))
	})

	t.Run("disable_rule_after_numeric_filter_column_deleted", func(t *testing.T) {
		testDisableAutomationRuleAfterNumericColumnDeleted(t, base, router, rulesPath)
	})

	t.Run("exact_date_across_skipped_midnight", func(t *testing.T) {
		request := basemanager.AutomationRule{
			TableID:           tableID,
			Name:              "Notify on local date",
			Enabled:           true,
			Events:            []string{"insert", "update"},
			FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{
				ColumnKey: table.ColumnsByName["event_time"].Key, FilterPredicate: "is", FilterTermModifier: "exact_date",
				FilterTerm: json.RawMessage(`"2018-11-03"`),
			}},
		}
		rule = basemanager.AutomationRule{}
		automationTestRequest(t, router, http.MethodPost, rulesPath, request, &rule)
		require.NotEmpty(t, rule.RuleID)
		request.RuleID = rule.RuleID
		require.Equal(t, request, rule)
		automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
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
		require.Equal(t, wantTrigger("insert", pks[1], pks[2]), capture.take())

		request.Filters[0].FilterTerm = json.RawMessage(`"2018-11-04"`)
		automationTestRequest(t, router, http.MethodPut, rulesPath, request, &rule)
		require.Equal(t, request, rule)
		automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
		require.Equal(t, []basemanager.AutomationRule{request}, rules.Rules)

		request.Filters[0].FilterTerm = json.RawMessage(`"2018-11-31"`)
		for _, method := range []string{http.MethodPost, http.MethodPut} {
			w := automationTestResponse(t, router, method, rulesPath, request)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", method, w.Body.String())
			require.Contains(t, w.Body.String(), "filter_term must be a date in YYYY-MM-DD format")
		}

		updates := make([]UpdatedRow, 0, len(pks))
		for _, pk := range pks {
			updates = append(updates, UpdatedRow{PrimaryKey: pk, Row: sqltypes.Row{"marker": "updated"}})
		}
		var updated UpdateRowsResponse
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{TableId: tableID, Updates: updates}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantTrigger("update", pks[3], pks[4]), capture.take())
	})

	t.Run("unix_epoch_matches_readable_datetime", func(t *testing.T) {
		key := table.ColumnsByName["event_time"].Key
		addRule := func(filter basemanager.AutomationFilter) string {
			t.Helper()
			var saved basemanager.AutomationRule
			automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
				TableID: tableID,
				Name:    filter.FilterPredicate, Enabled: true, Events: []string{"insert", "update"}, ColumnKeys: []string{key},
				FilterConjunction: "and", Filters: []basemanager.AutomationFilter{filter},
			}, &saved)
			return saved.RuleID
		}
		day, err := json.Marshal(time.Unix(0, 0).Local().Format(time.DateOnly))
		require.NoError(t, err)
		exact := addRule(basemanager.AutomationFilter{ColumnKey: key, FilterPredicate: "is", FilterTermModifier: "exact_date", FilterTerm: day})
		empty := addRule(basemanager.AutomationFilter{ColumnKey: key, FilterPredicate: "is_empty"})
		pks := postRows(t, []sqltypes.Row{
			{"marker": "epoch", "event_time": "1970-01-01T00:00:00Z"},
			{"marker": "epoch", "event_time": "1970-01-01T00:00:00.001Z"},
			{"marker": "epoch", "event_time": "1970-01-01T00:00:01Z"},
			{"marker": "epoch", "event_time": nil},
		})
		readTimes := func() []any {
			t.Helper()
			rows, err := table.ReadRows(pks, table.NewKVRowMeta(nil, nil), nil)
			require.NoError(t, err)
			var values []any
			for _, row := range rows {
				require.NotNil(t, row)
				values = append(values, row.Get(key))
			}
			return values
		}
		assert.Equal(t, []any{nil, time.UnixMilli(1), time.Unix(1, 0), nil}, readTimes())
		assert.ElementsMatch(t, []basemanager.AutomationTrigger{
			{RuleID: exact, Event: "insert", RowPKs: pks[1:3]},
			{RuleID: empty, Event: "insert", RowPKs: []uint64{pks[0], pks[3]}},
		}, capture.take())

		automationTestSQL(t, router, basePath+"/query", "UPDATE notify_rows SET event_time = '1970-01-01T00:00:00Z' WHERE marker = 'epoch'")
		assert.Equal(t, []any{nil, nil, nil, nil}, readTimes())
		assert.Equal(t, []basemanager.AutomationTrigger{
			{RuleID: empty, Event: "update", RowPKs: pks},
		}, capture.take())
	})

	t.Run("automation_rule_schema_snapshot", func(t *testing.T) {
		testAutomationRuleSchemaSnapshot(t, base, router, rulesPath)
	})
}

func TestAutomationNotificationFDBIntegration(t *testing.T) {
	const clusterEnv = "SEADB_TEST_AUTOMATION_FDB_CLUSTER_FILE"
	clusterFile := os.Getenv(clusterEnv)
	if clusterFile == "" {
		t.Skipf("set %s to a dedicated FoundationDB test cluster file", clusterEnv)
	}
	const childEnv = "SEADB_TEST_AUTOMATION_FDB_CHILD"
	if os.Getenv(childEnv) != "1" {
		executable, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "-test.run=^"+t.Name()+"$", "-test.timeout=45s", "-test.v")
		tmp := t.TempDir()
		cmd.Env = append(cmd.Environ(), childEnv+"=1", "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		t.Logf("\n%s", out)
		return
	}

	option.Storage.Backend = "fdb"
	option.Storage.FDBClusterFile = clusterFile
	option.Storage.KeyPrefix = "automation-test-" + uuid.NewString() + "/"
	initAutomationIntegration(t)

	baseID := uuid.NewString()
	t.Cleanup(func() { require.NoError(t, kv.Drop(baseID)) })
	base, err := basemanager.CreateBase(t.Context(), baseID, nil)
	require.NoError(t, err)
	t.Cleanup(base.Close)
	router := NewHTTPRouter()
	basePath := "/api/v1/" + baseID
	t.Run("disable_rule_after_numeric_filter_column_deleted", func(t *testing.T) {
		testDisableAutomationRuleAfterNumericColumnDeleted(t, base, router, basePath+"/automation-rules")
	})

	t.Run("automation_rule_schema_snapshot", func(t *testing.T) {
		testAutomationRuleSchemaSnapshot(t, base, router, basePath+"/automation-rules")
	})
}

func testDisableAutomationRuleAfterNumericColumnDeleted(t *testing.T, base *basemanager.Base, router http.Handler, rulesPath string) {
	t.Helper()
	tableID, err := base.CreateTableWithColumns("disable_numeric_rule", nil, []*sqltypes.Column{{Name: "amount", Type: "float64"}})
	require.NoError(t, err)
	table, err := base.GetTableByID(tableID, true, nil)
	require.NoError(t, err)
	columnKey := table.ColumnsByName["amount"].Key

	var rule basemanager.AutomationRule
	automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
		TableID: tableID,
		Name:    "Notify on amount", Enabled: true, Events: []string{"insert"}, FilterConjunction: "and",
		Filters: []basemanager.AutomationFilter{{ColumnKey: columnKey, FilterPredicate: "equal", FilterTerm: json.RawMessage(`1.0`)}},
	}, &rule)
	require.NotEmpty(t, rule.RuleID)
	require.NoError(t, table.DeleteColumn(columnKey, ""))

	var listed automationRuleListResponse
	listPath := rulesPath + "?table_id=" + tableID
	automationTestRequest(t, router, http.MethodGet, listPath, nil, &listed)
	require.Equal(t, []basemanager.AutomationRule{rule}, listed.Rules)
	require.Len(t, listed.Rules[0].Filters, 1)
	require.Equal(t, json.RawMessage(`1.0`), listed.Rules[0].Filters[0].FilterTerm)

	disable := rule
	disable.Enabled = false
	disable.Filters = slices.Clone(rule.Filters)
	disable.Filters[0].FilterTerm = json.RawMessage(`1`)
	var disabled basemanager.AutomationRule
	automationTestRequest(t, router, http.MethodPut, rulesPath, disable, &disabled)
	require.Equal(t, disable, disabled)

	disable.Filters[0].FilterTerm = json.RawMessage(`2`)
	w := automationTestResponse(t, router, http.MethodPut, rulesPath, disable)
	require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
	require.Contains(t, w.Body.String(), "invalid column_key")

	automationTestRequest(t, router, http.MethodGet, listPath, nil, &listed)
	require.Equal(t, []basemanager.AutomationRule{disabled}, listed.Rules)
}

func testAutomationRuleSchemaSnapshot(t *testing.T, base *basemanager.Base, router http.Handler, rulesPath string) {
	t.Helper()
	const optionID = "done"
	for _, bound := range []bool{false, true} {
		name := "local"
		if bound {
			name = "template"
		}
		t.Run(name, func(t *testing.T) {
			schemaBase := base
			if bound {
				templateID := uuid.NewString()
				t.Cleanup(func() { require.NoError(t, kv.Drop(templateID)) })
				var err error
				schemaBase, err = basemanager.CreateBase(t.Context(), templateID, &kv.TemplateInfo{TemplateBaseName: "rule_schema"})
				require.NoError(t, err)
				t.Cleanup(schemaBase.Close)
			}
			tableName := "rule_schema_" + name
			id, err := schemaBase.CreateTableWithColumns(tableName, nil, []*sqltypes.Column{{
				Name: "phase", Type: "single-select",
				Data: map[string]any{"options": []any{map[string]any{"id": optionID, "name": "Done"}}},
			}})
			require.NoError(t, err)
			schemaTable, err := schemaBase.GetTableByID(id, true, nil)
			require.NoError(t, err)
			if bound {
				id, err = base.CreateTableFromTemplate(t.Context(), "rule_schema_bound", schemaBase.ID, tableName)
				require.NoError(t, err)
			}
			key := schemaTable.ColumnsByName["phase"].Key
			var rule basemanager.AutomationRule
			automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
				TableID: id, Name: "Notify on completed phase", Enabled: true, Events: []string{"insert"}, FilterConjunction: "and",
				Filters: []basemanager.AutomationFilter{{ColumnKey: key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`)}},
			}, &rule)
			require.Equal(t, id, rule.TableID)
			if bound {
				rules, err := schemaTable.ReadAutomationRuleSnapshot()
				require.NoError(t, err)
				require.Empty(t, rules)
			}

			require.NoError(t, schemaTable.DeleteColumnOption(t.Context(), key, map[string]struct{}{optionID: {}}))
			for _, method := range []string{http.MethodPost, http.MethodPut} {
				w := automationTestResponse(t, router, method, rulesPath, rule)
				require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
				require.Contains(t, w.Body.String(), "filter_term must be an existing option ID")
			}
			rule.Enabled = false
			var disabled basemanager.AutomationRule
			automationTestRequest(t, router, http.MethodPut, rulesPath, rule, &disabled)
			require.Equal(t, rule, disabled)
		})
	}
}

func initAutomationIntegration(t *testing.T) *automationTestCapture {
	t.Helper()
	option.Storage.DataDir = t.TempDir()
	option.Testing.DisableAuthorization = true
	option.Metrics.MetricsInterval = 5

	require.NoError(t, kv.Init())
	t.Cleanup(kv.Shutdown)
	require.NoError(t, basemanager.Init(true))
	t.Cleanup(basemanager.Shutdown)
	require.NoError(t, execute.Init(option.Storage.DataDir))
	t.Cleanup(execute.Shutdown)
	optimizer.Init(option.GetDefaultSQLOptions())

	capture := new(automationTestCapture)
	original := addAutomationTask
	t.Cleanup(func() { addAutomationTask = original })
	option.Redis.Host = "test"
	addAutomationTask = func(task *basemanager.AutomationTask) {
		require.NotEmpty(t, task.BaseID)
		require.NotEmpty(t, task.TableID)
		require.NotEmpty(t, task.Triggers)
		capture.tasks++
		capture.triggers = append(capture.triggers, task.Triggers...)
	}
	return capture
}

type automationTestCapture struct {
	tasks    int
	triggers []basemanager.AutomationTrigger
}

func (c *automationTestCapture) take() []basemanager.AutomationTrigger {
	triggers := c.triggers
	*c = automationTestCapture{}
	return triggers
}

type automationTestQueryRow struct {
	PK    float64 `json:"_pk"`
	Phase string  `json:"phase"`
}

func automationTestSQL(t *testing.T, router http.Handler, path, sql string) []automationTestQueryRow {
	t.Helper()
	var response struct {
		Success bool                     `json:"success"`
		Results []automationTestQueryRow `json:"results"`
	}
	automationTestRequest(t, router, http.MethodPost, path, map[string]any{"sql": sql, "convert_keys": true}, &response)
	require.True(t, response.Success, "%s", sql)
	return response.Results
}

func automationTestRequest(t *testing.T, router http.Handler, method, path string, body, result any) {
	t.Helper()
	w := automationTestResponse(t, router, method, path, body)
	require.Equal(t, http.StatusOK, w.Code, "%s %s: %s", method, path, w.Body.String())
	if result != nil {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), result), "%s %s: %s", method, path, w.Body.String())
	}
}

func automationTestResponse(t *testing.T, router http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var payload []byte
	switch body := body.(type) {
	case nil:
	case []byte:
		payload = body
	default:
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

const testAutomationRuleID = "b6e82a1c-fc36-4d7f-b724-f55150221f0e"

func TestAutomationRuleMatch(t *testing.T) {
	table := &basemanager.Table{
		Base: &basemanager.Base{ID: "base"}, Id: "0001",
		ColumnsByKey: sqltypes.Columns{
			"note": {Key: "note", Name: "Note", Type: "text", Kind: sqltypes.KindString},
			"flag": {Key: "flag", Name: "Flag", Type: "bool", Kind: sqltypes.KindBool},
		},
	}
	compile := func(filters ...basemanager.AutomationFilter) func(sqltypes.SQLRow) bool {
		t.Helper()
		match, err := compileAutomationRule(table, basemanager.AutomationRule{
			FilterConjunction: "and", Filters: filters,
		})
		require.NoError(t, err)
		return match
	}
	note := compile(basemanager.AutomationFilter{ColumnKey: "note", FilterPredicate: "does_not_contain", FilterTerm: json.RawMessage(`"%"`)})
	flag := compile(basemanager.AutomationFilter{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage("true")})
	row := sqltypes.Row{"flag": true}
	require.True(t, note(row))
	require.NotContains(t, row, "note")
	require.True(t, note(sqltypes.Row{"note": "plain"}))
	require.False(t, note(sqltypes.Row{"note": "100%"}))
	row["note"] = true
	require.False(t, note(row))
	require.True(t, flag(row))
	require.True(t, compile([]basemanager.AutomationFilter{}...)(row))

	status := &sqltypes.Column{
		Key: "status", Name: "Status", Type: "single-select",
		Data: map[string]any{"options": []any{
			map[string]any{"id": "a", "name": "Same"},
			map[string]any{"id": "b", "name": "Same"},
		}},
	}
	status.FillColumnKind(nil)
	table.ColumnsByKey[status.Key] = status
	selected := basemanager.AutomationFilter{ColumnKey: status.Key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"a"`)}
	match := compile(selected)
	require.True(t, match(sqltypes.Row{"status": "a"}))
	require.False(t, match(sqltypes.Row{"status": "b"}))
	require.Equal(t, "Same", status.OptionsByKey["a"])
	require.Equal(t, "b", status.OptionsByName["Same"])

	_, err := compileAutomationRule(table, basemanager.AutomationRule{
		FilterConjunction: "or", Filters: []basemanager.AutomationFilter{
			selected,
			{ColumnKey: "note", FilterPredicate: "equal", FilterTerm: json.RawMessage(`"x"`)},
		},
	})
	require.ErrorContains(t, err, "filter 2 did not generate a predicate")
}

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
		{name: "enabled omitted", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "enabled must be a boolean"},
		{name: "null enabled", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":null,"events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "enabled must be a boolean"},
		{name: "string enabled", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":"false","events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "invalid automation rule request JSON"},
		{name: "missing filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and"}`, wantError: "filters must be an array"},
		{name: "null filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":null}`, wantError: "filters must be an array"},
		{name: "map filters", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":{}}`, wantError: "invalid automation rule request JSON"},
		{name: "invalid column keys", method: http.MethodPost, body: `{"table_id":"0001","name":"rule","enabled":true,"events":["update"],"column_keys":"note","filter_conjunction":"and","filters":[]}`, wantError: "invalid automation rule request JSON"},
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

func TestAutomationRuleMetaBaseRejected(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/automation-rules?table_id=0001", nil)
	request = mux.SetURLVars(request, map[string]string{"dtable-uuid": utils.MetabaseUUID})
	appErr := automationRulesCB(httptest.NewRecorder(), request)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusForbidden, appErr.Code)
}
