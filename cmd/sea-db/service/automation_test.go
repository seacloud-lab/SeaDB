package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/seafileltd/sea-db/cmd/common"
	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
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
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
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
		Events:            []string{automationInsert, automationUpdate},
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
	begin := func(t *testing.T) string {
		t.Helper()
		return "/api/v1/" + beginAutomationTxn(t, router, basePath) + "/txn"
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
		automationTestRequest(t, router, http.MethodPut, basePath+"/rows", UpdateRowsRequest{
			TableId: tableID, Updates: []UpdatedRow{{PrimaryKey: pks[0], Row: sqltypes.Row{"phase": "done"}}},
		}, &updated)
		require.True(t, updated.Success)
		require.Equal(t, wantBatch(automationUpdate, pks[0]), capture.take())
	})

	t.Run("explicit_insert_allocates_keys_and_publishes_on_commit", func(t *testing.T) {
		lastPK := postRows(t, []sqltypes.Row{{"phase": "pending", "marker": "sequence-baseline"}})[0]
		require.Empty(t, capture.take())
		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO notify_rows (phase, marker) VALUES ('done', 'explicit-one'), ('done', 'explicit-two')")
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		require.Equal(t, wantBatch(automationInsert, lastPK+1, lastPK+2), capture.take())

		rows := automationTestSQL(t, router, basePath+"/query", "SELECT _pk, phase FROM notify_rows WHERE marker IN ('explicit-one', 'explicit-two') ORDER BY _pk")
		require.Equal(t, []automationTestQueryRow{{PK: float64(lastPK + 1), Phase: "done"}, {PK: float64(lastPK + 2), Phase: "done"}}, rows)
	})

	t.Run("two_updates_match_each_write_not_final_state", func(t *testing.T) {
		pk := postRows(t, []sqltypes.Row{{"phase": "pending", "marker": "flip-state"}})[0]
		require.Empty(t, capture.take())
		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "UPDATE notify_rows SET phase = 'done' WHERE marker = 'flip-state'")
		const readRow = "SELECT _pk, phase FROM notify_rows WHERE marker = 'flip-state'"
		rows := automationTestSQL(t, router, txn+"/exec", readRow)
		require.Equal(t, []automationTestQueryRow{{PK: float64(pk), Phase: "done"}}, rows)
		require.Empty(t, capture.take())
		automationTestSQL(t, router, txn+"/exec", "UPDATE notify_rows SET phase = 'pending' WHERE marker = 'flip-state' AND phase = 'done'")
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		require.Equal(t, wantBatch(automationUpdate, pk), capture.take())

		rows = automationTestSQL(t, router, basePath+"/query", readRow)
		require.Equal(t, []automationTestQueryRow{{PK: float64(pk), Phase: "pending"}}, rows)
	})

	t.Run("rollback_discards_matching_insert", func(t *testing.T) {
		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO notify_rows (phase, marker) VALUES ('done', 'rollback-insert')")
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		require.Empty(t, capture.take())
		require.Empty(t, automationTestSQL(t, router, basePath+"/query", "SELECT _pk FROM notify_rows WHERE marker = 'rollback-insert'"))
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
		rows := automationTestSQL(t, router, basePath+"/query", "SELECT phase FROM "+table.Name)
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
		automationTestSQL(t, router, basePath+"/query", "INSERT INTO row_count_commit (phase) VALUES ('original')")
		requireCommittedRows(t, table, "original")

		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO row_count_commit (phase) VALUES ('replacement')")
		automationTestSQL(t, router, txn+"/exec", "DELETE FROM row_count_commit WHERE phase = 'original'")
		automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		requireCommittedRows(t, table, "replacement")
	})

	t.Run("explicit_delete_rollback_keeps_row_count", func(t *testing.T) {
		table := newRowCountTable(t, "row_count_rollback")
		automationTestSQL(t, router, basePath+"/query", "INSERT INTO row_count_rollback (phase) VALUES ('original')")
		requireCommittedRows(t, table, "original")

		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "DELETE FROM row_count_rollback WHERE phase = 'original'")
		require.Empty(t, automationTestSQL(t, router, txn+"/exec", "SELECT phase FROM row_count_rollback"))
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		requireCommittedRows(t, table, "original")
	})

	t.Run("explicit_insert_delete_commit_from_empty", func(t *testing.T) {
		table := newRowCountTable(t, "row_count_empty")
		requireCommittedRows(t, table)

		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO row_count_empty (phase) VALUES ('transient')")
		automationTestSQL(t, router, txn+"/exec", "DELETE FROM row_count_empty WHERE phase = 'transient'")
		automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		requireCommittedRows(t, table)
	})

	t.Run("explicit_delete_removes_pending_chunked_unique_key", func(t *testing.T) {
		testExplicitDeleteRemovesPendingChunkedUniqueKey(t, base, router, basePath, begin)
	})

	t.Run("replace_distinguishes_null_from_omitted_values", func(t *testing.T) {
		const tableName = "replace_null_values"
		id, err := base.CreateTableWithColumns(tableName, nil, []*sqltypes.Column{
			{Name: "lookup_key", Type: "text"}, {Name: "phase", Type: "text"},
		})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		require.NoError(t, table.CreateIndex(t.Context(), true, []string{"lookup_key"}))

		var rule basemanager.AutomationRule
		automationTestRequest(t, router, http.MethodPost, rulesPath, basemanager.AutomationRule{
			TableID: id,
			AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
				Name: "Notify on retained phase", Enabled: true, Events: []string{automationUpdate},
				FilterConjunction: "and",
				Filters: []basemanager.AutomationFilter{{
					ColumnKey: table.ColumnsByName["phase"].Key, FilterPredicate: "is", FilterTerm: json.RawMessage(`"retained"`),
				}},
			},
		}, &rule)
		require.NotEmpty(t, rule.RuleID)

		for _, tc := range []struct {
			name   string
			sql    string
			params []any
			row    sqltypes.Row
			phase  any
		}{
			{name: "sql_literal_null", sql: "REPLACE INTO replace_null_values (lookup_key, phase) VALUES (?, NULL)"},
			{name: "sql_bound_null", sql: "REPLACE INTO replace_null_values (lookup_key, phase) VALUES (?, ?)", params: []any{nil}},
			{name: "sql_omitted", sql: "REPLACE INTO replace_null_values (lookup_key) VALUES (?)", phase: "retained"},
			{name: "rows_null", row: sqltypes.Row{"phase": nil}},
			{name: "rows_omitted", row: sqltypes.Row{}, phase: "retained"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var seeded InsertRowsResponse
				automationTestRequest(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
					TableId: id, Rows: []sqltypes.Row{{"lookup_key": tc.name, "phase": "retained"}},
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
				require.Equal(t, sqltypes.Row{"_pk": pk, "phase": tc.phase}, row)
				if tc.phase == nil {
					require.Empty(t, capture.take())
				} else {
					require.Equal(t, []basemanager.AutomationBatch{{
						BaseID: baseID, TableID: id, RuleID: rule.RuleID, Event: automationUpdate, RowPKs: []uint64{uint64(pk)},
					}}, capture.take())
				}
			})
		}
	})

	t.Run("online_index_excludes_explicit_transaction", func(t *testing.T) {
		for _, end := range []string{"commit", "rollback", "failed_commit"} {
			t.Run(end, func(t *testing.T) {
				name := "index_after_" + end
				id, err := base.CreateTableWithColumns(name, nil, []*sqltypes.Column{
					{Name: "phase", Type: "text"}, {Name: "first_key", Type: "text"},
				})
				require.NoError(t, err)
				table, err := base.GetTableByID(id, true, nil)
				require.NoError(t, err)
				require.NoError(t, table.CreateIndex(t.Context(), true, []string{"first_key"}))

				txn := begin(t)
				insert := "INSERT INTO " + name + " (phase, first_key) VALUES ('staged', 'a')"
				if end == "failed_commit" {
					w := automationTestResponse(t, router, http.MethodPost, txn+"/exec", QueryRequest{Sql: insert + ", ('duplicate', 'a')"})
					require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
				} else {
					automationTestSQL(t, router, txn+"/exec", insert)
				}
				indexPath := basePath + "/index"
				indexReq := AddIndexRequest{TableID: id, Columns: []string{"phase"}, Sync: true}
				w := automationTestResponse(t, router, http.MethodPost, indexPath, indexReq)
				require.Equal(t, http.StatusConflict, w.Code, "%s", w.Body.String())
				require.JSONEq(t, fmt.Sprintf(`{"error_message":%q}`, basemanager.ErrExplicitTxnInProgress.Error()), w.Body.String())
				if end == "failed_commit" {
					w := automationTestResponse(t, router, http.MethodPost, txn+"/commit", nil)
					require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
				} else {
					automationTestRequest(t, router, http.MethodPost, txn+"/"+end, nil, nil)
				}

				var indexResp AddIndexResponse
				automationTestRequest(t, router, http.MethodPost, indexPath, indexReq, &indexResp)
				require.True(t, indexResp.Success)
				table, err = base.GetTableByID(id, true, nil)
				require.NoError(t, err)
				phaseKey := table.ColumnsByName["phase"].Key
				indexes := table.GetIndexes(basemanager.IndexMatchExact, phaseKey)
				require.Len(t, indexes, 1)
				rtx, err := base.NewReadTx()
				require.NoError(t, err)
				defer rtx.Close()
				items := indexes[0].Scan(nil, false, rtx)
				var phases []any
				for item := range items.Range() {
					phases = append(phases, item.Value[phaseKey])
				}
				require.NoError(t, items.Error())
				if end == "commit" {
					require.Equal(t, []any{"staged"}, phases)
				} else {
					require.Empty(t, phases)
				}
			})
		}
	})

	t.Run("failed_statement_rejects_commit", func(t *testing.T) {
		id, err := base.CreateTableWithColumns("statement_rollback", nil, []*sqltypes.Column{
			{Name: "phase", Type: "text"},
			{Name: "first_key", Type: "text"},
			{Name: "second_key", Type: "text"},
		})
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		for _, column := range []string{"first_key", "second_key"} {
			require.NoError(t, table.CreateIndex(t.Context(), true, []string{column}))
			table, err = base.GetTableByID(id, true, nil)
			require.NoError(t, err)
		}
		automationTestSQL(t, router, basePath+"/query", "INSERT INTO statement_rollback (phase, first_key, second_key) VALUES ('first', 'a', 'x'), ('second', 'b', 'y')")
		rule := installAutomationInsertRule(t, router, basePath, id)
		require.Empty(t, capture.take())

		assertUnchanged := func(t *testing.T) {
			t.Helper()
			var response struct {
				Success bool           `json:"success"`
				Results []sqltypes.Row `json:"results"`
			}
			automationTestRequest(t, router, http.MethodPost, basePath+"/query", map[string]any{
				"sql": "SELECT phase, first_key, second_key FROM statement_rollback ORDER BY phase", "convert_keys": true,
			}, &response)
			require.True(t, response.Success)
			require.Equal(t, []sqltypes.Row{
				{"phase": "first", "first_key": "a", "second_key": "x"},
				{"phase": "second", "first_key": "b", "second_key": "y"},
			}, response.Results)
			count, err := table.RowCount()
			require.NoError(t, err)
			require.EqualValues(t, 2, count)
			require.Empty(t, capture.take())
		}
		assertUnchanged(t)

		logs := logtest.NewGlobal()
		for _, tc := range []struct{ name, sql string }{
			{"replace_conflicting_unique_targets", "REPLACE INTO statement_rollback (phase, first_key, second_key) VALUES ('staged', 'c', 'z'), ('conflict', 'a', 'y')"},
			{"insert_duplicate", "INSERT INTO statement_rollback (phase, first_key, second_key) VALUES ('staged', 'c', 'z'), ('duplicate', 'a', 'w')"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				txn := begin(t)
				logs.Reset()
				w := automationTestResponse(t, router, http.MethodPost, txn+"/exec", map[string]any{"sql": tc.sql})
				require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
				require.True(t, slices.ContainsFunc(logs.AllEntries(), func(entry *log.Entry) bool {
					return strings.Contains(entry.Message, basemanager.ErrIndexEntryDuplicated.Error())
				}), "expected unique index conflict")
				w = automationTestResponse(t, router, http.MethodPost, txn+"/commit", nil)
				require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
				assertUnchanged(t)
			})
		}

		t.Run("canceled_after_staging", func(t *testing.T) {
			id := beginAutomationTxn(t, router, basePath)
			txn, err := sqltxn.LookupTxn(id)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx = basemanager.WithAutomationRowObserver(ctx, &basemanager.AutomationRowObserver{
				RefColumns: func(string) []string { return nil },
				Match: func(string, sqltypes.SQLRow) []string {
					cancel()
					return []string{rule.RuleID}
				},
				OnCommit: capture.publish,
			})
			err = txn.WithTxn(func(_ *basemanager.Base, tx kv.Txn) error {
				_, err := table.Insert(ctx, []sqltypes.Row{{
					table.ColumnsByName["phase"].Key:      "canceled",
					table.ColumnsByName["first_key"].Key:  "c",
					table.ColumnsByName["second_key"].Key: "z",
				}}, tx.(kv.WTX))
				return err
			})
			require.ErrorIs(t, err, context.Canceled)
			w := automationTestResponse(t, router, http.MethodPost, "/api/v1/"+id+"/txn/commit", nil)
			require.Equal(t, http.StatusBadRequest, w.Code, "%s", w.Body.String())
			require.JSONEq(t, `{"error_message":"request canceled"}`, w.Body.String())
			assertUnchanged(t)
		})
	})

	var deleted struct {
		Success bool `json:"success"`
	}
	automationTestRequest(t, router, http.MethodDelete, rulesPath, map[string]string{"table_id": tableID, "rule_id": rule.RuleID}, &deleted)
	require.True(t, deleted.Success)
	automationTestRequest(t, router, http.MethodGet, listPath, nil, &rules)
	require.NotNil(t, rules.Rules)
	require.Empty(t, rules.Rules)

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
			Events:            []string{automationInsert, automationUpdate},
			FilterConjunction: "and",
			Filters: []basemanager.AutomationFilter{{
				ColumnKey: table.ColumnsByName["event_time"].Key, FilterPredicate: "is", FilterTermModifier: "exact_date",
				FilterTerm: json.RawMessage(`"2018-11-03"`),
			}},
		}}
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
		require.Equal(t, wantBatch(automationInsert, pks[1], pks[2]), capture.take())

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
		require.Equal(t, wantBatch(automationUpdate, pks[3], pks[4]), capture.take())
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
	capture := initAutomationIntegration(t)

	baseID := uuid.NewString()
	t.Cleanup(func() { require.NoError(t, kv.Drop(baseID)) })
	base, err := basemanager.CreateBase(t.Context(), baseID, nil)
	require.NoError(t, err)
	t.Cleanup(base.Close)
	router := NewHTTPRouter()
	basePath := "/api/v1/" + baseID
	begin := func(t *testing.T) string {
		t.Helper()
		return "/api/v1/" + beginAutomationTxn(t, router, basePath) + "/txn"
	}
	newTable := func(t *testing.T, name string, columns []*sqltypes.Column) *basemanager.Table {
		t.Helper()
		id, err := base.CreateTableWithColumns(name, nil, columns)
		require.NoError(t, err)
		table, err := base.GetTableByID(id, true, nil)
		require.NoError(t, err)
		return table
	}
	assertCommitted := func(t *testing.T, table *basemanager.Table, want ...automationTestQueryRow) {
		t.Helper()
		rows := automationTestSQL(t, router, basePath+"/query", "SELECT _pk, phase FROM "+table.Name+" ORDER BY _pk")
		require.ElementsMatch(t, want, rows)
		count, err := table.RowCount()
		require.NoError(t, err)
		require.Equal(t, int64(len(want)), count)
	}

	t.Run("explicit_commit_and_rollback_keep_row_count", func(t *testing.T) {
		table := newTable(t, "fdb_row_count", []*sqltypes.Column{{Name: "phase", Type: "text"}})
		rule := installAutomationInsertRule(t, router, basePath, table.Id)
		const selectRows = "SELECT _pk, phase FROM fdb_row_count ORDER BY _pk"
		assertCommitted(t, table)

		txn := begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO fdb_row_count (phase) VALUES ('original')")
		rows := automationTestSQL(t, router, txn+"/exec", selectRows)
		require.Len(t, rows, 1)
		original := rows[0]
		require.Equal(t, "original", original.Phase)
		require.Positive(t, original.PK)
		assertCommitted(t, table)
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
		assertCommitted(t, table, original)
		require.Equal(t, []basemanager.AutomationBatch{{
			BaseID: baseID, TableID: table.Id, RuleID: rule.RuleID, Event: automationInsert, RowPKs: []uint64{uint64(original.PK)},
		}}, capture.take())

		txn = begin(t)
		automationTestSQL(t, router, txn+"/exec", "INSERT INTO fdb_row_count (phase) VALUES ('discarded')")
		rows = automationTestSQL(t, router, txn+"/exec", selectRows)
		require.Len(t, rows, 2)
		require.Equal(t, "discarded", rows[1].Phase)
		assertCommitted(t, table, original)
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		assertCommitted(t, table, original)
		require.Empty(t, capture.take())

		txn = begin(t)
		automationTestSQL(t, router, txn+"/exec", "DELETE FROM fdb_row_count WHERE phase = 'original'")
		require.Empty(t, automationTestSQL(t, router, txn+"/exec", selectRows))
		assertCommitted(t, table, original)
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		assertCommitted(t, table, original)
		require.Empty(t, capture.take())
	})

	t.Run("explicit_delete_removes_pending_chunked_unique_key", func(t *testing.T) {
		testExplicitDeleteRemovesPendingChunkedUniqueKey(t, base, router, basePath, begin)
	})

	t.Run("implicit_insert_reports_committed_segment_on_failure", func(t *testing.T) {
		columns := []*sqltypes.Column{{Name: "phase", Type: "text"}, {Name: "lookup_key", Type: "text"}}
		first := sqltypes.Row{"phase": "committed", "lookup_key": "new"}
		second := sqltypes.Row{"phase": "conflict", "lookup_key": "existing"}
		// The second row must rotate the write transaction before checking its unique key.
		payload := strings.Repeat("x", 98_000)
		for i := range 48 {
			name := fmt.Sprintf("payload_%d", i)
			columns = append(columns, &sqltypes.Column{Name: name, Type: "text"})
			first[name], second[name] = payload, payload
		}
		table := newTable(t, "fdb_insert_segment", columns)
		require.NoError(t, table.CreateIndex(t.Context(), true, []string{"lookup_key"}))
		automationTestSQL(t, router, basePath+"/query", "INSERT INTO fdb_insert_segment (phase, lookup_key) VALUES ('seed', 'existing')")
		seeded := automationTestSQL(t, router, basePath+"/query", "SELECT _pk, phase FROM fdb_insert_segment")
		require.Len(t, seeded, 1)
		rule := installAutomationInsertRule(t, router, basePath, table.Id)
		require.Empty(t, capture.take())

		logs := logtest.NewGlobal()
		w := automationTestResponse(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
			TableId: table.Id, Rows: []sqltypes.Row{first, second},
		})
		require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
		require.True(t, slices.ContainsFunc(logs.AllEntries(), func(entry *log.Entry) bool {
			return strings.Contains(entry.Message, basemanager.ErrIndexEntryDuplicated.Error())
		}), "expected unique index conflict after rotation")
		var response InsertRowsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		require.NotEmpty(t, response.ErrorMessage)
		require.Equal(t, 1, response.RowCount)
		require.Len(t, response.PrimaryKeys, 1)
		pk := response.PrimaryKeys[0]
		assertCommitted(t, table, seeded[0], automationTestQueryRow{PK: float64(pk), Phase: "committed"})
		require.Equal(t, []basemanager.AutomationBatch{{
			BaseID: baseID, TableID: table.Id, RuleID: rule.RuleID, Event: automationInsert, RowPKs: []uint64{pk},
		}}, capture.take())
	})

	t.Run("implicit_replace_reports_committed_segment_on_failure", func(t *testing.T) {
		columns := []*sqltypes.Column{
			{Name: "phase", Type: "text"}, {Name: "first_key", Type: "text"}, {Name: "second_key", Type: "text"},
		}
		first := sqltypes.Row{"phase": "inserted", "first_key": "c", "second_key": "z"}
		second := sqltypes.Row{"phase": "conflict", "first_key": "a", "second_key": "y"}
		// Each replacement fits by itself; together they exceed the FDB segment budget.
		payload := strings.Repeat("x", 98_000)
		for i := range 48 {
			name := fmt.Sprintf("payload_%d", i)
			columns = append(columns, &sqltypes.Column{Name: name, Type: "text"})
			first[name], second[name] = payload, payload
		}
		table := newTable(t, "fdb_replace_segment", columns)
		for _, column := range []string{"first_key", "second_key"} {
			require.NoError(t, table.CreateIndex(t.Context(), true, []string{column}))
		}
		automationTestSQL(t, router, basePath+"/query", "INSERT INTO fdb_replace_segment (phase, first_key, second_key) VALUES ('first', 'a', 'x'), ('second', 'b', 'y')")
		seeded := automationTestSQL(t, router, basePath+"/query", "SELECT _pk, phase FROM fdb_replace_segment ORDER BY _pk")
		require.Len(t, seeded, 2)
		rule := installAutomationInsertRule(t, router, basePath, table.Id)
		require.Empty(t, capture.take())

		logs := logtest.NewGlobal()
		w := automationTestResponse(t, router, http.MethodPost, basePath+"/rows", InsertRowsRequest{
			TableId: table.Id, Replace: true, Rows: []sqltypes.Row{first, second},
		})
		require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
		require.True(t, slices.ContainsFunc(logs.AllEntries(), func(entry *log.Entry) bool {
			return strings.Contains(entry.Message, basemanager.ErrIndexEntryDuplicated.Error())
		}), "expected unique index conflict after rotation")
		var response InsertRowsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		require.Equal(t, 1, response.RowCount)
		require.Len(t, response.PrimaryKeys, 1)
		pk := response.PrimaryKeys[0]
		assertCommitted(t, table, seeded[0], seeded[1], automationTestQueryRow{PK: float64(pk), Phase: "inserted"})
		require.Equal(t, []basemanager.AutomationBatch{{
			BaseID: baseID, TableID: table.Id, RuleID: rule.RuleID, Event: automationInsert, RowPKs: []uint64{pk},
		}}, capture.take())
	})

	t.Run("explicit_write_budget_does_not_commit_a_segment", func(t *testing.T) {
		// Each row fits the budget on its own; the two rows together exceed it.
		const payloadColumns = 48
		columns := []*sqltypes.Column{{Name: "phase", Type: "text"}}
		names := []string{"phase"}
		parameters := make([]any, payloadColumns+1)
		payload := strings.Repeat("x", 98_000)
		for i := range payloadColumns {
			name := fmt.Sprintf("payload_%d", i)
			columns = append(columns, &sqltypes.Column{Name: name, Type: "text"})
			names = append(names, name)
			parameters[i+1] = payload
		}
		table := newTable(t, "fdb_write_budget", columns)
		installAutomationInsertRule(t, router, basePath, table.Id)
		sql := "INSERT INTO fdb_write_budget (" + strings.Join(names, ", ") + ") VALUES (?" + strings.Repeat(", ?", payloadColumns) + ")"
		txn := begin(t)
		parameters[0] = "first"
		automationTestRequest(t, router, http.MethodPost, txn+"/exec", QueryRequest{Sql: sql, Params: parameters}, nil)
		rows := automationTestSQL(t, router, txn+"/exec", "SELECT phase FROM fdb_write_budget")
		require.Equal(t, []automationTestQueryRow{{Phase: "first"}}, rows)
		assertCommitted(t, table)
		require.Empty(t, capture.take())

		// HTTP hides internal errors; confirm the budget guard, not an unrelated failure.
		logs := logtest.NewGlobal()
		parameters[0] = "second"
		w := automationTestResponse(t, router, http.MethodPost, txn+"/exec", QueryRequest{Sql: sql, Params: parameters})
		require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
		require.True(t, slices.ContainsFunc(logs.AllEntries(), func(entry *log.Entry) bool {
			return strings.Contains(entry.Message, "row write exceeds fdb transaction size budget")
		}), "expected explicit transaction budget error")
		assertCommitted(t, table)
		require.Empty(t, capture.take())
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)
		assertCommitted(t, table)
		require.Empty(t, capture.take())
	})

	t.Run("disable_rule_after_numeric_filter_column_deleted", func(t *testing.T) {
		testDisableAutomationRuleAfterNumericColumnDeleted(t, base, router, basePath+"/automation-rules")
	})

	t.Run("template_table_creation_retries_after_explicit_transaction", func(t *testing.T) {
		ctx := t.Context()
		t.Cleanup(func() { require.NoError(t, kv.Drop(utils.MetabaseUUID)) })
		require.NoError(t, metabase.SetupMetabase())
		t.Cleanup(metabase.Shutdown)

		const templateName = "txn_template"
		const username = "test@auth.local"
		templateID := uuid.NewString()
		t.Cleanup(func() { require.NoError(t, kv.Drop(templateID)) })
		templateBase, err := basemanager.CreateBase(ctx, templateID, &kv.TemplateInfo{TemplateBaseName: templateName})
		require.NoError(t, err)
		t.Cleanup(templateBase.Close)

		const indexedTemplate = "indexed_template"
		const primaryOnlyTemplate = "primary_only_template"
		columns := []*sqltypes.Column{{Name: "phase", Type: "text"}}
		indexedID, err := templateBase.CreateTableWithColumns(indexedTemplate, nil, columns)
		require.NoError(t, err)
		indexed, err := templateBase.GetTableByID(indexedID, true, nil)
		require.NoError(t, err)
		require.NoError(t, indexed.CreateIndex(ctx, true, []string{"phase"}))
		_, err = templateBase.CreateTable(primaryOnlyTemplate)
		require.NoError(t, err)
		_, err = metabase.CreateTemplateMeta(ctx, templateID, templateName, username, true)
		require.NoError(t, err)

		requireNotCreated := func(name string) {
			t.Helper()
			_, err := base.GetTableByName(name, true, nil)
			require.ErrorIs(t, err, basemanager.ErrTableNotExist)
			bindings, err := metabase.GetTemplateTablesForUpgrade(ctx, templateID, 0, 10)
			require.NoError(t, err)
			require.Empty(t, bindings)
		}
		txn := begin(t)
		tablesPath := basePath + "/tables"
		req := CreateTableRequest{TableName: "bound_with_index", TemplateTableName: indexedTemplate}
		w := automationTestResponse(t, router, http.MethodPost, tablesPath, req)
		require.Equal(t, http.StatusConflict, w.Code, "%s", w.Body.String())
		require.JSONEq(t, fmt.Sprintf(`{"error_message":%q}`, basemanager.ErrExplicitTxnInProgress.Error()), w.Body.String())
		requireNotCreated(req.TableName)

		importMeta := &common.TableMetadata{Name: "imported_with_index", TemplateTableName: indexedTemplate, Columns: columns}
		imported, appErr := createImportTable(ctx, username, base, importMeta)
		require.Nil(t, imported)
		require.Equal(t, &appError{Message: basemanager.ErrExplicitTxnInProgress.Error(), Code: http.StatusConflict}, appErr)
		requireNotCreated(importMeta.Name)

		automationTestRequest(t, router, http.MethodPost, tablesPath, CreateTableRequest{
			TableName: "bound_primary_only", TemplateTableName: primaryOnlyTemplate,
		}, nil)
		automationTestRequest(t, router, http.MethodPost, txn+"/rollback", nil, nil)

		var response CreateTableResponse
		automationTestRequest(t, router, http.MethodPost, tablesPath, req, &response)
		table, err := base.GetTableByID(response.TableId, true, nil)
		require.NoError(t, err)
		indexes := table.GetIndexes(basemanager.IndexMatchExact, table.ColumnsByName["phase"].Key)
		require.Len(t, indexes, 1)
		require.True(t, indexes[0].Unique)

		rowsPath := basePath + "/rows"
		insert := InsertRowsRequest{TableId: table.Id, Rows: []sqltypes.Row{{"phase": "duplicate"}}}
		var inserted InsertRowsResponse
		automationTestRequest(t, router, http.MethodPost, rowsPath, insert, &inserted)
		require.Equal(t, 1, inserted.RowCount)
		logs := logtest.NewGlobal()
		w = automationTestResponse(t, router, http.MethodPost, rowsPath, insert)
		require.Equal(t, http.StatusInternalServerError, w.Code, "%s", w.Body.String())
		require.True(t, slices.ContainsFunc(logs.AllEntries(), func(entry *log.Entry) bool {
			return strings.Contains(entry.Message, basemanager.ErrIndexEntryDuplicated.Error())
		}), "expected unique index conflict")
	})

	t.Run("automation_rule_schema_snapshot", func(t *testing.T) {
		testAutomationRuleSchemaSnapshot(t, base)
	})
}

func testExplicitDeleteRemovesPendingChunkedUniqueKey(t *testing.T, base *basemanager.Base, router http.Handler, basePath string, begin func(*testing.T) string) {
	t.Helper()
	for _, verb := range []string{"INSERT", "REPLACE"} {
		t.Run(strings.ToLower(verb), func(t *testing.T) {
			name := "delete_chunked_after_" + strings.ToLower(verb)
			id, err := base.CreateTableWithColumns(name, nil, []*sqltypes.Column{
				{Name: "phase", Type: "text"}, {Name: "lookup_key", Type: "text"},
			})
			require.NoError(t, err)
			table, err := base.GetTableByID(id, true, nil)
			require.NoError(t, err)
			require.NoError(t, table.CreateIndex(t.Context(), true, []string{"lookup_key"}))

			longKey := strings.Repeat("x", basemanager.ChunkThreshold+1)
			write := func(path, verb, phase string) {
				t.Helper()
				automationTestRequest(t, router, http.MethodPost, path, QueryRequest{
					Sql: verb + " INTO " + name + " (phase, lookup_key) VALUES (?, ?)", Params: []any{phase, longKey},
				}, nil)
			}
			queryPath := basePath + "/query"
			if verb == "REPLACE" {
				write(queryPath, "INSERT", "original")
			}
			txn := begin(t)
			write(txn+"/exec", verb, "transient")
			selectRows := "SELECT phase FROM " + name
			require.Equal(t, []automationTestQueryRow{{Phase: "transient"}}, automationTestSQL(t, router, txn+"/exec", selectRows))
			automationTestSQL(t, router, txn+"/exec", "DELETE FROM "+name+" WHERE phase = 'transient'")
			automationTestRequest(t, router, http.MethodPost, txn+"/commit", nil, nil)
			require.Empty(t, automationTestSQL(t, router, queryPath, selectRows))

			write(queryPath, "INSERT", "reinserted")
			require.Equal(t, []automationTestQueryRow{{Phase: "reinserted"}}, automationTestSQL(t, router, queryPath, selectRows))
		})
	}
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
			Name: "Notify on amount", Enabled: true, Events: []string{automationInsert}, FilterConjunction: "and",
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
				Name: "Notify on completed phase", Enabled: true, Events: []string{automationInsert}, FilterConjunction: "and",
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

			if tc.bound && option.Storage.Backend == "pebble" {
				t.Run("busy_source", func(t *testing.T) {
					tx, err := schemaBase.NewWriteTx()
					require.NoError(t, err)
					defer tx.Close()

					appErr := serveAutomationRuleRequest(httptest.NewRecorder(), http.MethodPost, user, stale, create, base)
					require.NotNil(t, appErr)
					require.ErrorIs(t, appErr.Error, kv.ErrCrossBaseReadBusy)
					require.Equal(t, http.StatusConflict, appErr.Code)
					require.Equal(t, "conflict with another transaction", appErr.Message)
				})
			}

			schemaTable, err := schemaBase.GetTableByID(schemaTableID, true, nil)
			require.NoError(t, err)
			require.NoError(t, schemaTable.DeleteColumnOption(column.Key, "", map[string]struct{}{optionID: {}}, nil))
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
	option.General.TransactionTimeout = 300
	option.Metrics.MetricsInterval = 5

	require.NoError(t, kv.Init())
	t.Cleanup(kv.Shutdown)
	require.NoError(t, basemanager.Init(true))
	t.Cleanup(basemanager.Shutdown)
	require.NoError(t, execute.Init(option.Storage.DataDir))
	t.Cleanup(execute.Shutdown)
	optimizer.Init(option.GetDefaultSQLOptions())

	capture := new(automationTestCapture)
	previousPublisher := automationPublisher
	t.Cleanup(func() { ConfigureAutomationPublisher(previousPublisher) })
	ConfigureAutomationPublisher(capture.publish)
	sqltxn.Init()
	t.Cleanup(sqltxn.Shutdown)
	return capture
}

func beginAutomationTxn(t *testing.T, router http.Handler, basePath string) string {
	t.Helper()
	var response beginTxnResponse
	automationTestRequest(t, router, http.MethodPost, basePath+"/txn/begin", nil, &response)
	require.NotEmpty(t, response.TxnId)
	t.Cleanup(func() { sqltxn.Rollback(response.TxnId) })
	return response.TxnId
}

func installAutomationInsertRule(t *testing.T, router http.Handler, basePath, tableID string) basemanager.AutomationRule {
	t.Helper()
	var rule basemanager.AutomationRule
	automationTestRequest(t, router, http.MethodPost, basePath+"/automation-rules", basemanager.AutomationRule{
		TableID: tableID,
		AutomationRuleDefinition: basemanager.AutomationRuleDefinition{
			Name: "Notify on insert", Enabled: true, Events: []string{automationInsert},
			FilterConjunction: "and", Filters: []basemanager.AutomationFilter{},
		},
	}, &rule)
	require.NotEmpty(t, rule.RuleID)
	return rule
}

type automationTestCapture struct {
	mu      sync.Mutex
	batches []basemanager.AutomationBatch
}

func (c *automationTestCapture) publish(batches []basemanager.AutomationBatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batches = append(c.batches, batches...)
}

func (c *automationTestCapture) take() []basemanager.AutomationBatch {
	c.mu.Lock()
	defer c.mu.Unlock()
	batches := c.batches
	c.batches = nil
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
