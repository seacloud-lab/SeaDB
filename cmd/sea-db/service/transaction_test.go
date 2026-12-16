package service

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/sqltxn"
	"github.com/seafileltd/sea-db/utils"
)

const txnTestUser = "txn-user"

func TestMain(m *testing.M) {
	option.Storage.Backend = "fdb"
	if v := os.Getenv("SEADB_FDB_CLUSTER_FILE"); v != "" {
		option.Storage.FDBClusterFile = v
	}
	dir, err := os.MkdirTemp("", "seadb-txn-test-")
	if err != nil {
		fmt.Printf("failed to create temp dir: %v\n", err)
		os.Exit(1)
	}
	option.Storage.DataDir = dir
	option.General.TransactionTimeout = 300
	option.Testing.DisableAuthorization = true

	if err := kv.Init(); err != nil {
		fmt.Printf("failed to init: %v\n", err)
		os.RemoveAll(dir)
		os.Exit(1)
	}
	sqltxn.Init()
	code := m.Run()
	sqltxn.Shutdown()
	os.RemoveAll(dir)
	os.Exit(code)
}

func TestTxnCommitTooLarge(t *testing.T) {
	baseID, base := mustTxnTextBase(t)
	defer kv.Drop(baseID)
	defer base.Close()

	txnID := beginSQLTxn(t, baseID)
	value := strings.Repeat("x", 100000)
	for i := 0; i < 120; i++ {
		execSQLTxn(t, txnID, "INSERT INTO TxnRows (body) VALUES (?)", value)
	}
	appErr := commitSQLTxn(t, txnID)
	if appErr == nil || appErr.Code != http.StatusBadRequest || appErr.Message != "transaction too large" {
		t.Fatalf("commit err = %+v, want 400 transaction too large", appErr)
	}
	if values := scanBodyValues(t, base); len(values) != 0 {
		t.Fatalf("rows after failed commit = %d, want 0", len(values))
	}
}

func TestTxnCommitConflict(t *testing.T) {
	baseID, base := mustTxnTextBase(t)
	defer kv.Drop(baseID)
	defer base.Close()

	table, err := base.GetTableByName("TxnRows", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	col := table.ColumnsByName["body"]
	if _, err := table.Insert(context.Background(), []sqltypes.Row{{col.Key: "old"}}, nil); err != nil {
		t.Fatal(err)
	}

	txnA := beginSQLTxn(t, baseID)
	txnB := beginSQLTxn(t, baseID)
	execSQLTxn(t, txnA, "UPDATE TxnRows SET body = ?", "a")
	execSQLTxn(t, txnB, "UPDATE TxnRows SET body = ?", "b")
	if appErr := commitSQLTxn(t, txnA); appErr != nil {
		t.Fatalf("first commit: %s: %v", appErr.Message, appErr.Error)
	}
	appErr := commitSQLTxn(t, txnB)
	if appErr == nil || appErr.Code != http.StatusConflict || appErr.Message != "conflict with another transaction" {
		t.Fatalf("commit err = %+v, want 409 conflict with another transaction", appErr)
	}
	values := scanBodyValues(t, base)
	if len(values) != 1 || values[0] != "a" {
		t.Fatalf("committed values = %#v, want [a]", values)
	}
}

func mustTxnTextBase(t *testing.T) (string, *basemanager.Base) {
	t.Helper()
	baseID := uuid.NewString()
	base, err := basemanager.GetBase(baseID, true)
	if err != nil {
		kv.Drop(baseID)
		t.Fatal(err)
	}
	if _, err := base.CreateTableWithColumns("TxnRows", nil, []*sqltypes.Column{
		{Name: "body", Type: "text"},
	}); err != nil {
		base.Close()
		kv.Drop(baseID)
		t.Fatal(err)
	}
	return baseID, base
}

func txnRequest(target string, body []byte, vars map[string]string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	req = mux.SetURLVars(req, vars)
	ctx := context.WithValue(req.Context(), utils.UserInfoKey, &utils.UserInfo{
		UserName:  txnTestUser,
		IsJWTAuth: false,
	})
	return req.WithContext(ctx)
}

func beginSQLTxn(t *testing.T, baseID string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := txnRequest("/api/v1/txn/"+baseID, nil, map[string]string{"dtable-uuid": baseID})
	if appErr := beginTxnCB(rec, req); appErr != nil {
		t.Fatalf("begin: %s: %v", appErr.Message, appErr.Error)
	}
	var resp beginTxnResponse
	if err := sonic.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.TxnId == "" {
		t.Fatal("empty txn id")
	}
	return resp.TxnId
}

func execSQLTxn(t *testing.T, txnID, sql string, params ...any) {
	t.Helper()
	body, err := sonic.Marshal(struct {
		SQL    string `json:"sql"`
		Params []any  `json:"parameters"`
	}{SQL: sql, Params: params})
	if err != nil {
		t.Fatal(err)
	}
	req := txnRequest("/exec", body, map[string]string{"txn-id": txnID})
	if appErr := execTxnCB(httptest.NewRecorder(), req); appErr != nil {
		t.Fatalf("exec %s: %s: %v", sql, appErr.Message, appErr.Error)
	}
}

func commitSQLTxn(t *testing.T, txnID string) *appError {
	t.Helper()
	req := txnRequest("/commit", nil, map[string]string{"txn-id": txnID})
	return commitTxnCB(httptest.NewRecorder(), req)
}

func scanBodyValues(t *testing.T, base *basemanager.Base) []any {
	t.Helper()
	table, err := base.GetTableByName("TxnRows", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	col := table.ColumnsByName["body"]
	if col == nil {
		t.Fatal("body column missing")
	}
	meta := table.NewKVRowMeta(nil, basemanager.BuildChunkedColumnIndex(table.Columns))
	rtx, err := base.NewReadTx()
	if err != nil {
		t.Fatal(err)
	}
	defer rtx.Close()

	var values []any
	it := table.ScanKVRows(meta, rtx)
	for row := range it.Range() {
		values = append(values, row.Get(col.Key))
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	return values
}
