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
	definition := basemanager.AutomationRuleDefinition{
		Name:              "Notify on done",
		Enabled:           true,
		Events:            []string{"insert", "update"},
		FilterConjunction: "and",
		Filters: []basemanager.AutomationFilter{{
			ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"done"`),
		}},
	}
	var rule basemanager.AutomationRule
	automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{TableID: tableID, AutomationRuleDefinition: definition}, &rule)
	require.NotEmpty(t, rule.RuleID)
	require.Equal(t, tableID, rule.TableID)
	require.Equal(t, definition, rule.AutomationRuleDefinition)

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

	postRows := func(t *testing.T, rows []sqltypes.Row) []uint64 {
		t.Helper()
		var response InsertRowsResponse
		automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{TableId: tableID, Rows: rows}, &response)
		require.Equal(t, len(rows), response.RowCount)
		require.Len(t, response.PrimaryKeys, len(rows))
		return response.PrimaryKeys
	}
	wantBatch := func(event string, pks ...uint64) []basemanager.AutomationBatch {
		return []basemanager.AutomationBatch{{BaseID: baseID, TableID: tableID, RuleID: rule.RuleID, Event: event, RowPKs: pks}}
	}
	t.Run("rows_first_match_at_201", func(t *testing.T) {
		rows := make([]sqltypes.Row, 201)
		for i := range rows {
			rows[i] = sqltypes.Row{"phase": "pending"}
		}
		rows[200]["phase"] = "done"
		pks := postRows(t, rows)
		require.Equal(t, wantBatch("insert", pks[200]), capture.take())

		var updated UpdateRowsResponse
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: pks[0], Row: sqltypes.Row{"phase": "done"}}},
		}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantBatch("update", pks[0]), capture.take())
	})

	t.Run("write_and_rule_snapshot", func(t *testing.T) {
		pk := postRows(t, []sqltypes.Row{{"phase": "pending"}})[0]
		require.Zero(t, capture.tasks)
		ctx, task := prepareAutomationTask(t.Context(), table, nil)
		require.NotNil(t, task)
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
		require.Equal(t, wantBatch("update", pk, pk), capture.take())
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
		require.Equal(t, wantBatch("insert", pks[0], pks[2], pks[4], pks[5]), capture.take())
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
		require.Equal(t, wantBatch("update", pks[0], pks[4], pks[5]), capture.take())

		queryPath := basePath + "/query"
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET phase = 'done' WHERE marker = 'filtered'")
		require.Empty(t, capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = 'new' WHERE marker = 'new'")
		require.Empty(t, capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = NULL WHERE marker = 'new'")
		require.Equal(t, wantBatch("update", pks[4]), capture.take())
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
		require.Equal(t, wantBatch("insert", pks...), capture.take())
		updates := make([]UpdatedRow, len(pks))
		for i, pk := range pks {
			updates[i] = UpdatedRow{PrimaryKey: pk, Row: sqltypes.Row{"marker": "api-bulk"}}
		}
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{TableId: tableID, Updates: updates}, nil)
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantBatch("update", pks...), capture.take())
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
		require.Equal(t, wantBatch("insert", pks...), capture.take())
		automationTestSQL(t, router, queryPath, "UPDATE notify_rows SET marker = 'changed' WHERE marker = 'sql-bulk'")
		require.Equal(t, 1, capture.tasks)
		require.Equal(t, wantBatch("update", pks...), capture.take())
	})

	t.Run("failure_does_not_enqueue_partial_write", func(t *testing.T) {
		id, err := base.CreateTableWithColumns("unique_rows", nil, []*sqltypes.Column{{Name: "code", Type: "text"}})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		require.NoError(t, table.CreateIndex(t.Context(), true, []string{"code"}))
		automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
			TableID: id, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
				Name: "Notify on insert", Enabled: true, Events: []string{"insert"},
				FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
			},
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
			AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
				Name: "Notify on retained phase", Enabled: true, Events: []string{"update"},
				FilterConjunction: "and",
				Filters: []basemanager.AutomationFilter{{
					ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: term,
				}},
			},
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
					require.Equal(t, []basemanager.AutomationBatch{{
						BaseID: baseID, TableID: id, RuleID: rule.RuleID, Event: "update", RowPKs: []uint64{uint64(pk)},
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
				require.Equal(t, []basemanager.AutomationBatch{{
					BaseID: baseID, TableID: id, RuleID: rule.RuleID, Event: "update", RowPKs: []uint64{pk},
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
		require.Equal(t, wantBatch("update", pk, pk), capture.take())
	})

	var deleted struct {
		Success bool `json:"success"`
	}
	automationTestRequest(t, router, http.MethodDelete, rulesPath, map[string]string{"table_id": tableID, "rule_id": rule.RuleID}, &deleted)
	require.True(t, deleted.Success)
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
			TableID: id, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
				Name: "Watch note", Enabled: true, Events: []string{"update"}, ColumnKeys: []string{key},
				FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
			},
		}, &rule)
		require.Equal(t, []string{key}, rule.ColumnKeys)
		require.NoError(t, table.DeleteColumn(key, ""))
		fresh, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		_, task := prepareAutomationTask(t.Context(), fresh, nil)
		require.Nil(t, task)
		rule.Enabled = false
		automationTestRequest(t, router, http.MethodPut, rulesPath, rule, nil)
		rule.ColumnKeys = []string{"missing"}
		w := automationTestResponse(t, router, http.MethodPut, rulesPath, rule)
		require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
		require.Contains(t, w.Body.String(), "column_keys")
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
		encodedSize := func(definition basemanager.AutomationRuleDefinition) int {
			t.Helper()
			encoded, err := json.Marshal(definition)
			require.NoError(t, err)
			return len(encoded)
		}

		const enabledSize = 99_999
		const staleTerm, currentTerm = "x<y", "x<z"
		var definition basemanager.AutomationRuleDefinition
		require.NoError(t, json.Unmarshal(ruleBody("", true, staleTerm), &definition))
		name += strings.Repeat("x", enabledSize-encodedSize(definition))

		var rule basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPost, rulesPath, ruleBody("", true, staleTerm), &rule)
		require.NotEmpty(t, rule.RuleID)
		require.Equal(t, enabledSize, encodedSize(rule.AutomationRuleDefinition))
		var current basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPut, rulesPath, ruleBody(rule.RuleID, true, currentTerm), &current)
		require.Equal(t, enabledSize, encodedSize(current.AutomationRuleDefinition))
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
		require.Equal(t, 100_000, encodedSize(listed.Rules[0].AutomationRuleDefinition))
	})

	t.Run("disable_rule_after_numeric_filter_column_deleted", func(t *testing.T) {
		testDisableAutomationRuleAfterNumericColumnDeleted(t, base, router, rulesPath)
	})

	t.Run("exact_date_across_skipped_midnight", func(t *testing.T) {
		request := basemanager.AutomationRule{TableID: tableID, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
			Name:              "Notify on local date",
			Enabled:           true,
			Events:            []string{"insert", "update"},
			FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{
				ColumnKey: table.ColumnsByName["event_time"].Key, FilterPredicate: "is", FilterTermModifier: "exact_date",
				FilterTerm: json.RawMessage(`"2018-11-03"`),
			}},
		}}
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
		require.Equal(t, wantBatch("insert", pks[1], pks[2]), capture.take())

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
		require.Equal(t, wantBatch("update", pks[3], pks[4]), capture.take())
	})

	t.Run("unix_epoch_matches_readable_datetime", func(t *testing.T) {
		key := table.ColumnsByName["event_time"].Key
		addRule := func(filter basemanager.AutomationFilter) string {
			t.Helper()
			var saved basemanager.AutomationRule
			automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
				TableID: tableID, AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
					Name: filter.FilterPredicate, Enabled: true, Events: []string{"insert", "update"}, ColumnKeys: []string{key},
					FilterConjunction: "and", Filters: []basemanager.AutomationFilter{filter},
				},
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
		assert.ElementsMatch(t, []basemanager.AutomationBatch{
			{BaseID: baseID, TableID: tableID, RuleID: exact, Event: "insert", RowPKs: pks[1:3]},
			{BaseID: baseID, TableID: tableID, RuleID: empty, Event: "insert", RowPKs: []uint64{pks[0], pks[3]}},
		}, capture.take())

		automationTestSQL(t, router, basePath+"/query", "UPDATE notify_rows SET event_time = '1970-01-01T00:00:00Z' WHERE marker = 'epoch'")
		assert.Equal(t, []any{nil, nil, nil, nil}, readTimes())
		assert.Equal(t, []basemanager.AutomationBatch{
			{BaseID: baseID, TableID: tableID, RuleID: empty, Event: "update", RowPKs: pks[1:3]},
		}, capture.take())
	})

	t.Run("automation_rule_schema_snapshot", func(t *testing.T) {
		testAutomationRuleSchemaSnapshot(t, base)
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
		testAutomationRuleSchemaSnapshot(t, base)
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
		AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
			Name: "Notify on amount", Enabled: true, Events: []string{"insert"}, FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{ColumnKey: columnKey, FilterPredicate: "equal", FilterTerm: json.RawMessage(`1.0`)}},
		},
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

func testAutomationRuleSchemaSnapshot(t *testing.T, base *basemanager.Base) {
	t.Helper()
	const columnName, optionID, optionName = "phase", "done", "Done"
	for _, tc := range []struct {
		name  string
		bound bool
	}{
		{name: "local"},
		{name: "template", bound: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schemaBase := base
			if tc.bound {
				templateID := uuid.NewString()
				t.Cleanup(func() { require.NoError(t, kv.Drop(templateID)) })
				var err error
				schemaBase, err = basemanager.CreateBase(t.Context(), templateID, &kv.TemplateInfo{TemplateBaseName: "rule_schema"})
				require.NoError(t, err)
				t.Cleanup(schemaBase.Close)
			}
			schemaTableName := "rule_schema_" + tc.name
			schemaTableID, err := schemaBase.CreateTableWithColumns(schemaTableName, nil, []*sqltypes.Column{{
				Name: columnName, Type: "single-select",
				Data: map[string]any{"options": []any{map[string]any{"id": optionID, "name": optionName}}},
			}})
			require.NoError(t, err)
			tableID := schemaTableID
			if tc.bound {
				tableID, err = base.CreateTableFromTemplate(t.Context(), "rule_schema_bound", schemaBase.ID, schemaTableName)
				require.NoError(t, err)
			}

			// Load the same snapshot the handler uses before dispatching the save.
			stale, err := base.GetTableByID(tableID, true, nil)
			require.NoError(t, err)
			require.Equal(t, tc.bound, stale.IsBoundTable())
			if tc.bound {
				require.Equal(t, schemaTableID, stale.TemplateTableID)
			}
			column := stale.ColumnsByName[columnName]
			require.NotNil(t, column)
			require.Equal(t, optionName, column.OptionsByKey[optionID])
			user := &utils.UserInfo{IsJWTAuth: true, Tables: []string{stale.Name}, Permissions: []string{utils.PermAll}}
			create := automationRuleRequest{AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
				Name: "Notify on completed phase", Enabled: true, Events: []string{"insert"}, FilterConjunction: "and",
				Filters: []basemanager.AutomationFilter{{ColumnKey: column.Key, FilterPredicate: "is", FilterTerm: json.RawMessage(fmt.Sprintf("%q", optionID))}},
			}}
			save := func(method string, table *basemanager.Table, req automationRuleRequest) basemanager.AutomationRule {
				t.Helper()
				w := httptest.NewRecorder()
				require.Nil(t, serveAutomationRuleRequest(w, method, user, table, req, base))
				require.Equal(t, http.StatusOK, w.Code)
				var rule basemanager.AutomationRule
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &rule))
				return rule
			}
			stored := save(http.MethodPost, stale, create)
			require.NotEmpty(t, stored.RuleID)
			require.Equal(t, create.AutomationRuleDefinition, stored.AutomationRuleDefinition)

			schemaTable, err := schemaBase.GetTableByID(schemaTableID, true, nil)
			require.NoError(t, err)
			require.NoError(t, schemaTable.DeleteColumnOption(t.Context(), column.Key, map[string]struct{}{optionID: {}}))
			fresh, err := base.GetTableByID(tableID, true, nil)
			require.NoError(t, err)
			require.Equal(t, optionName, column.OptionsByKey[optionID])
			freshColumn := fresh.ColumnsByKey[column.Key]
			require.NotNil(t, freshColumn)
			require.NotContains(t, freshColumn.OptionsByKey, optionID)
			if tc.bound {
				// Only the template metadata changed; the local hash still matches.
				require.Equal(t, stale.Hash, fresh.Hash)
			} else {
				require.NotEqual(t, stale.Hash, fresh.Hash)
			}

			enabledUpdate := create
			enabledUpdate.RuleID = stored.RuleID
			enabledUpdate.Name = "Renamed rule"
			changedDisable := enabledUpdate
			changedDisable.AutomationRuleDefinition.Enabled = false
			changedDisable.Enabled = &changedDisable.AutomationRuleDefinition.Enabled
			changedDisable.Filters = slices.Clone(enabledUpdate.Filters)
			changedDisable.Filters[0].FilterPredicate = "is_not"
			for _, scenario := range []struct {
				name, method string
				req          automationRuleRequest
			}{
				{name: "create", method: http.MethodPost, req: create},
				{name: "update enabled", method: http.MethodPut, req: enabledUpdate},
				{name: "disable with changed filter", method: http.MethodPut, req: changedDisable},
			} {
				appErr := serveAutomationRuleRequest(httptest.NewRecorder(), scenario.method, user, stale, scenario.req, base)
				require.NotNil(t, appErr, scenario.name)
				require.ErrorIs(t, appErr.Error, basemanager.ErrAutomationRuleSchemaChanged, scenario.name)
				require.Equal(t, http.StatusConflict, appErr.Code, scenario.name)
			}

			appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPost, user, fresh, create, base)
			require.NotNil(t, appErr)
			require.Equal(t, http.StatusBadRequest, appErr.Code)
			require.Contains(t, appErr.Message, "filter_term must be an existing option ID")
			rules, err := base.ReadAutomationRuleSnapshot(tableID)
			require.NoError(t, err)
			require.Equal(t, []basemanager.AutomationRule{stored}, rules)

			disable := enabledUpdate
			disable.AutomationRuleDefinition.Enabled = false
			disable.Enabled = &disable.AutomationRuleDefinition.Enabled
			disabled := save(http.MethodPut, stale, disable)
			require.Equal(t, basemanager.AutomationRule{
				TableID: tableID, RuleID: stored.RuleID, AutomationRuleDefinition: disable.AutomationRuleDefinition,
			}, disabled)
			rules, err = base.ReadAutomationRuleSnapshot(tableID)
			require.NoError(t, err)
			require.Equal(t, []basemanager.AutomationRule{disabled}, rules)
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
	addAutomationTask = func(batches []basemanager.AutomationBatch) {
		capture.tasks++
		capture.batches = append(capture.batches, batches...)
	}
	return capture
}

type automationTestCapture struct {
	tasks   int
	batches []basemanager.AutomationBatch
}

func (c *automationTestCapture) take() []basemanager.AutomationBatch {
	batches := c.batches
	*c = automationTestCapture{}
	return batches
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
			AutomationRuleDefinition: basemanager.AutomationRuleDefinition{FilterConjunction: "and", Filters: filters},
		})
		require.NoError(t, err)
		return match
	}
	note := compile(basemanager.AutomationFilter{ColumnKey: "note", FilterPredicate: "does_not_contain", FilterTerm: json.RawMessage(`"x"`)})
	flag := compile(basemanager.AutomationFilter{ColumnKey: "flag", FilterPredicate: "is", FilterTerm: json.RawMessage("true")})
	row := sqltypes.Row{"flag": true}
	require.True(t, note(row))
	require.NotContains(t, row, "note")
	row["note"] = true
	require.False(t, note(row))
	require.True(t, flag(row))
	require.True(t, compile([]basemanager.AutomationFilter{}...)(row))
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
		{name: "invalid rule ID", method: http.MethodDelete, body: `{"table_id":"0001","rule_id":"invalid"}`, wantError: "invalid rule_id"},
		{name: "no rule ID", method: http.MethodPut, body: `{"table_id":"0001","name":"rule","enabled":false,"events":["insert"],"filter_conjunction":"and","filters":[]}`, wantError: "invalid rule_id"},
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
			if tc.method == http.MethodPut {
				store.current = &basemanager.AutomationRule{TableID: table.Id, RuleID: testAutomationRuleID}
			}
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

func TestDisabledUnchangedAutomationRuleSkipsFilterCompile(t *testing.T) {
	const filters = `[
		{"column_key":"missing_select","filter_predicate":"is_any_of","filter_term":["a", "b"]},
		{"column_key":"missing_text","filter_predicate":"contains","filter_term":"x<y"}
	]`
	table := &basemanager.Table{Id: "0001", Name: "Issues"}
	user := &utils.UserInfo{}

	var original basemanager.AutomationRuleDefinition
	require.NoError(t, json.Unmarshal([]byte(`{"name":"stored","enabled":true,"events":["insert"],"filter_conjunction":"and","filters":`+filters+`}`), &original))
	value, err := json.Marshal(original)
	require.NoError(t, err)
	stored := basemanager.AutomationRule{TableID: table.Id, RuleID: testAutomationRuleID}
	require.NoError(t, json.Unmarshal(value, &stored.AutomationRuleDefinition))

	const body = `{"table_id":"0001","rule_id":"` + testAutomationRuleID + `","name":"renamed","enabled":false,"events":["update"],"filter_conjunction":"and","filters":` + filters + `}`
	readRequest := func(body string) automationRuleRequest {
		t.Helper()
		request := httptest.NewRequest(http.MethodPut, "/automation-rules", strings.NewReader(body))
		_, _, req, err := readAutomationRuleRequest(request)
		require.NoError(t, err)
		return req
	}
	disable := readRequest(body)
	require.NotEqual(t, stored.Filters[0].FilterTerm, disable.Filters[0].FilterTerm)
	require.NotEqual(t, stored.Filters[1].FilterTerm, disable.Filters[1].FilterTerm)

	store := &testAutomationRuleStore{current: &stored}
	recorder := httptest.NewRecorder()
	require.Nil(t, serveAutomationRuleRequest(recorder, http.MethodPut, user, table, disable, store))
	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, http.MethodPut, store.method)
	require.Equal(t, testAutomationRuleID, store.ruleID)
	require.Zero(t, store.snapshotReads)
	require.JSONEq(t, body, recorder.Body.String())

	reenable := readRequest(strings.Replace(body, `"enabled":false`, `"enabled":true`, 1))
	store = &testAutomationRuleStore{current: store.current}
	appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPut, user, table, reenable, store)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusBadRequest, appErr.Code)
	require.Contains(t, appErr.Message, "invalid column_key")
	require.Empty(t, store.method)
	require.Empty(t, store.ruleID)

	changed := readRequest(strings.Replace(body, `"x<y"`, `"x>y"`, 1))
	store = &testAutomationRuleStore{current: &stored}
	appErr = serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPut, user, table, changed, store)
	require.NotNil(t, appErr)
	require.Equal(t, http.StatusBadRequest, appErr.Code)
	require.Contains(t, appErr.Message, "invalid column_key")
	require.Equal(t, http.MethodPut, store.method)
	require.Zero(t, store.snapshotReads)
	require.Empty(t, store.ruleID)
	require.Same(t, &stored, store.current)

	for _, missing := range []struct {
		err     error
		message string
	}{
		{message: "automation rule not found"},
		{err: basemanager.ErrTableNotExist, message: "table not found"},
	} {
		store = &testAutomationRuleStore{err: missing.err}
		appErr = serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPut, user, table, disable, store)
		require.NotNil(t, appErr)
		require.Equal(t, http.StatusNotFound, appErr.Code)
		require.Equal(t, missing.message, appErr.Message)
		require.Equal(t, http.MethodPut, store.method)
		require.Zero(t, store.snapshotReads)
		require.Empty(t, store.ruleID)
	}
}

func TestSameAutomationFilterTerms(t *testing.T) {
	for _, tc := range []struct {
		name, left, right string
		same              bool
	}{
		{name: "object key order", left: `{"a":1,"b":[true,null]}`, right: `{"b":[true, null], "a":1}`, same: true},
		{name: "array order", left: `["a","b"]`, right: `["b","a"]`},
		{name: "large numbers", left: `9007199254740992`, right: `9007199254740993`},
		{name: "adjacent integers beyond int64", left: `9223372036854775808`, right: `9223372036854775809`},
		{name: "number spelling", left: `1`, right: `1.0`, same: true},
		{name: "equivalent exponent", left: `1`, right: `10e-1`, same: true},
		{name: "signed zero", left: `0`, right: `-0.0e+7`, same: true},
		{name: "extreme positive exponent", left: `1e9223372036854775808`, right: `10e9223372036854775807`, same: true},
		{name: "extreme negative exponent", left: `1e-9223372036854775808`, right: `10e-9223372036854775809`, same: true},
		{name: "distinct extreme exponents", left: `1e9223372036854775808`, right: `1e-9223372036854775808`},
		{name: "nonzero below float64 range", left: `0`, right: `1e-400`},
		{name: "number and numeric string", left: `1`, right: `"1"`},
		{name: "omitted and null", right: `null`},
		{name: "both omitted", same: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.same, sameAutomationFilterTerms(json.RawMessage(tc.left), json.RawMessage(tc.right)))
		})
	}
}

func TestAutomationRuleValueLimitIsBadRequest(t *testing.T) {
	table := &basemanager.Table{Id: "0001", Name: "Issues"}
	user := &utils.UserInfo{}
	for _, method := range []string{http.MethodPost, http.MethodPut} {
		store := &testAutomationRuleStore{err: basemanager.ErrAutomationRuleValueLimit}
		req := automationRuleRequest{AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
			Name: "rule", Enabled: true, Events: []string{"insert"}, FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
		}}
		if method == http.MethodPut {
			req.RuleID = testAutomationRuleID
		}
		appErr := serveAutomationRuleRequest(httptest.NewRecorder(), method, user, table, req, store)
		require.NotNil(t, appErr)
		require.Equal(t, http.StatusBadRequest, appErr.Code)
		require.Equal(t, "automation rule exceeds the 100000 byte value limit", appErr.Message)
		require.Equal(t, method, store.method)
	}
}

type testAutomationRuleStore struct {
	method, tableID, ruleID string
	err                     error
	current                 *basemanager.AutomationRule
	snapshotReads           int
}

func (store *testAutomationRuleStore) CreateAutomationRule(table *basemanager.Table, definition basemanager.AutomationRuleDefinition) (basemanager.AutomationRule, error) {
	store.method, store.tableID = http.MethodPost, table.Id
	return basemanager.AutomationRule{TableID: table.Id, RuleID: testAutomationRuleID, AutomationRuleDefinition: definition}, store.err
}

func (store *testAutomationRuleStore) ReadAutomationRuleSnapshot(tableID string) ([]basemanager.AutomationRule, error) {
	store.method, store.tableID = http.MethodGet, tableID
	store.snapshotReads++
	if store.current == nil || store.current.TableID != tableID {
		return []basemanager.AutomationRule{}, store.err
	}
	return []basemanager.AutomationRule{*store.current}, store.err
}

func (store *testAutomationRuleStore) UpdateAutomationRule(table *basemanager.Table, ruleID string, definition basemanager.AutomationRuleDefinition, validateCurrent func(basemanager.AutomationRuleDefinition) (bool, error)) (basemanager.AutomationRule, error) {
	store.method, store.tableID = http.MethodPut, table.Id
	if store.err != nil {
		return basemanager.AutomationRule{}, store.err
	}
	if store.current == nil || store.current.TableID != table.Id || store.current.RuleID != ruleID {
		return basemanager.AutomationRule{}, basemanager.ErrAutomationRuleNotExist
	}
	if validateCurrent != nil {
		if _, err := validateCurrent(store.current.AutomationRuleDefinition); err != nil {
			return basemanager.AutomationRule{}, err
		}
	}
	rule := basemanager.AutomationRule{TableID: table.Id, RuleID: ruleID, AutomationRuleDefinition: definition}
	store.ruleID, store.current = ruleID, &rule
	return rule, nil
}

func (store *testAutomationRuleStore) DeleteAutomationRule(tableID, ruleID string) error {
	store.method, store.tableID, store.ruleID = http.MethodDelete, tableID, ruleID
	return store.err
}
