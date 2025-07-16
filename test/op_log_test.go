package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/steinfletcher/apitest"
	"github.com/stretchr/testify/assert"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
)

const op_log_uuid = "91a377f3-6bce-4e80-a894-b421b28010ce"

func TestSingleOpLog(t *testing.T) {
	originAccessWriter := service.AccessLog.Writer()
	service.AccessLog.SetOutput(os.Stdout)
	defer func() {
		service.AccessLog.SetOutput(originAccessWriter)
	}()
	originSlowWriter := service.SlowLog.Writer()
	service.SlowLog.SetOutput(os.Stdout)
	defer func() {
		service.SlowLog.SetOutput(originSlowWriter)
	}()

	handler := service.NewHTTPRouter()

	bm.EnableOpLog = true
	bm.OpLogTestMode = true
	option.General.OpLogDeleteRestoreThreshold = 1
	defer func() {
		option.General.OpLogDeleteRestoreThreshold = 50
		bm.OpLogTestMode = false
		bm.EnableOpLog = false
	}()

	base, err := bm.GetBase(op_log_uuid, false)
	if err != nil {
		t.Errorf("failed to get base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
		t.FailNow()
	}

	testAddRowSingleOp(t, table.Id, handler)
	testUpdateRowSingleOp(t, table.Id, handler)
	testDeleteRowSingleOp(t, table.Id, handler)
}

func TestBatchRowsOp(t *testing.T) {
	originAccessWriter := service.AccessLog.Writer()
	service.AccessLog.SetOutput(os.Stdout)
	defer func() {
		service.AccessLog.SetOutput(originAccessWriter)
	}()
	originSlowWriter := service.SlowLog.Writer()
	service.SlowLog.SetOutput(os.Stdout)
	defer func() {
		service.SlowLog.SetOutput(originSlowWriter)
	}()

	handler := service.NewHTTPRouter()

	bm.EnableOpLog = true
	bm.OpLogTestMode = true
	option.General.OpLogDeleteRestoreThreshold = 1
	defer func() {
		option.General.OpLogDeleteRestoreThreshold = 50
		bm.OpLogTestMode = false
		bm.EnableOpLog = false
	}()

	base, err := bm.GetBase(op_log_uuid, false)
	if err != nil {
		t.Errorf("failed to get base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
		t.FailNow()
	}

	testBatchAddRows(t, table.Id, handler)
	testBatchUpdateRows(t, table.Id, handler)
	testBatchDeleteRows(t, table.Id, handler)

	testDifferentBatchOps(t, table.Id, handler)
}

func testAddRowSingleOp(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody := service.TestQueryBody{
		Sql: "INSERT INTO Table1(`名称`) VALUES ('row1')",
	}
	bm.TestOpLogWg.Add(1)
	req, _ := json.Marshal(reqBody)
	apitest.New("insert-one-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	addOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.AddRowOP, addOp.OpType)
	assert.EqualValues(t, "test@auth.local", addOp.Author)

	var insertRow map[string]interface{}
	_ = json.Unmarshal([]byte(addOp.Operation), &insertRow)

	assert.Equal(t, tableId, insertRow["table_id"])

	assert.Equal(t, "row1", insertRow["row_data"].(map[string]interface{})["0000"])
}

func testUpdateRowSingleOp(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody := service.TestQueryBody{
		Sql: "UPDATE Table1 SET `名称`='row1_edit' WHERE `名称`='row1';",
	}
	bm.TestOpLogWg.Add(1)
	req, _ := json.Marshal(reqBody)
	apitest.New("update-one-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	updateOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.UpdateRowOP, updateOp.OpType)
	assert.EqualValues(t, "test@auth.local", updateOp.Author)

	var updateLink map[string]interface{}
	_ = json.Unmarshal([]byte(updateOp.Operation), &updateLink)

	assert.Equal(t, tableId, updateLink["table_id"])

	assert.Equal(t, "row1_edit", updateLink["updated"].(map[string]interface{})["0000"])
	assert.Equal(t, "row1", updateLink["old_row"].(map[string]interface{})["0000"])
	assert.Equal(t, "test@auth.local", updateLink["updated"].(map[string]interface{})["_last_modifier"])
}

func testDeleteRowSingleOp(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody := service.TestQueryBody{
		Sql: "DELETE FROM Table1 WHERE `名称` ='row1_edit';",
	}
	bm.TestOpLogWg.Add(1)
	req, _ := json.Marshal(reqBody)
	apitest.New("delete-one-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	deleteOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.DeleteRowOP, deleteOp.OpType)
	assert.EqualValues(t, "test@auth.local", deleteOp.Author)

	var deleteRow map[string]interface{}
	_ = json.Unmarshal([]byte(deleteOp.Operation), &deleteRow)

	assert.Equal(t, tableId, deleteRow["table_id"])

	assert.Equal(t, "row1_edit", deleteRow["row_data"].(map[string]interface{})["0000"])
}

func testBatchAddRows(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	// two consecutive batch insertions, we should only get one batch op_log.
	reqBody1 := service.TestQueryBody{
		Sql: "INSERT INTO Table1(`名称`) VALUES ('row1'),('row2')",
	}
	reqBody2 := service.TestQueryBody{
		Sql: "INSERT INTO Table1(`名称`) VALUES ('row3'),('row4')",
	}
	bm.TestOpLogWg.Add(1)
	start := time.Now()

	req, _ := json.Marshal(reqBody1)
	apitest.New("insert-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	req, _ = json.Marshal(reqBody2)
	apitest.New("insert-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()
	end := time.Now()
	// the interval of refresh is at least 5s
	assert.GreaterOrEqual(t, end.Sub(start).Seconds(), float64(5.0))

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	addOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.AddRowsOP, addOp.OpType)
	assert.EqualValues(t, "test@auth.local", addOp.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(addOp.Operation), &batchRow)

	assert.EqualValues(t, float64(4.0), batchRow["count"])
	assert.EqualValues(t, tableId, batchRow["table_id"])
}

func testBatchUpdateRows(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	// two consecutive batch insertions, we should only get one batch op_log.
	reqBody1 := service.TestQueryBody{
		Sql: "UPDATE Table1 SET `名称`='row_a_edit' WHERE `名称` IN ('row1','row2');",
	}
	reqBody2 := service.TestQueryBody{
		Sql: "UPDATE Table1 SET `名称`='row_b_edit' WHERE `名称` IN ('row3','row4');",
	}
	bm.TestOpLogWg.Add(1)
	start := time.Now()

	req, _ := json.Marshal(reqBody1)
	apitest.New("update-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	req, _ = json.Marshal(reqBody2)
	apitest.New("update-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()
	end := time.Now()
	// the interval of refresh is at least 5s
	assert.GreaterOrEqual(t, end.Sub(start).Seconds(), float64(5.0))

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	addOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.UpdateRowsOP, addOp.OpType)
	assert.EqualValues(t, "test@auth.local", addOp.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(addOp.Operation), &batchRow)

	assert.EqualValues(t, float64(4.0), batchRow["count"])
	assert.EqualValues(t, tableId, batchRow["table_id"])
}

func testBatchDeleteRows(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody1 := service.TestQueryBody{
		Sql: "DELETE FROM Table1 WHERE `名称` IN ('row_a_edit','row_b_edit');",
	}
	bm.TestOpLogWg.Add(1)
	start := time.Now()

	req, _ := json.Marshal(reqBody1)
	apitest.New("delete-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()
	end := time.Now()
	// the interval of refresh is at least 5s
	assert.GreaterOrEqual(t, end.Sub(start).Seconds(), float64(5.0))

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	delOP := logs[len(logs)-1]
	assert.EqualValues(t, bm.DeleteRowsOP, delOP.OpType)
	assert.EqualValues(t, "test@auth.local", delOP.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(delOP.Operation), &batchRow)

	assert.EqualValues(t, float64(4.0), batchRow["count"])
	assert.EqualValues(t, tableId, batchRow["table_id"])
}

func testDifferentBatchOps(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	// two different Op, we will get two op logs.
	reqBody1 := service.TestQueryBody{
		Sql: "INSERT INTO Table1(`名称`) VALUES ('row1'),('row2')",
	}
	reqBody2 := service.TestQueryBody{
		Sql: "DELETE FROM Table1 WHERE `名称` in ('row1','row2');",
	}
	// two ops, persister will persist twice
	bm.TestOpLogWg.Add(2)
	start := time.Now()

	req, _ := json.Marshal(reqBody1)
	apitest.New("insert-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	time.Sleep(1 * time.Second)

	req, _ = json.Marshal(reqBody2)
	apitest.New("del-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()
	end := time.Now()
	assert.Less(t, end.Sub(start).Seconds(), float64(2.0))

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)
	sort.Slice(logs, func(i, j int) bool {
		return logs[i].OpTime < logs[j].OpTime
	})

	delOp := logs[len(logs)-1]

	assert.EqualValues(t, bm.DeleteRowsOP, delOp.OpType)
	assert.EqualValues(t, "test@auth.local", delOp.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(delOp.Operation), &batchRow)

	assert.EqualValues(t, float64(2.0), batchRow["count"])
	assert.EqualValues(t, tableId, batchRow["table_id"])

	addOp := logs[len(logs)-2]
	assert.EqualValues(t, bm.AddRowsOP, addOp.OpType)
	assert.EqualValues(t, "test@auth.local", addOp.Author)

	var batchAddRow map[string]interface{}
	_ = json.Unmarshal([]byte(addOp.Operation), &batchAddRow)

	assert.EqualValues(t, float64(2.0), batchAddRow["count"])
	assert.EqualValues(t, tableId, batchAddRow["table_id"])
}

func TestRecordBatchDel(t *testing.T) {
	originAccessWriter := service.AccessLog.Writer()
	service.AccessLog.SetOutput(os.Stdout)
	defer func() {
		service.AccessLog.SetOutput(originAccessWriter)
	}()
	originSlowWriter := service.SlowLog.Writer()
	service.SlowLog.SetOutput(os.Stdout)
	defer func() {
		service.SlowLog.SetOutput(originSlowWriter)
	}()

	handler := service.NewHTTPRouter()

	bm.EnableOpLog = true
	bm.OpLogTestMode = true
	option.General.OpLogDeleteRestoreThreshold = 2
	defer func() {
		option.General.OpLogDeleteRestoreThreshold = 50
		bm.OpLogTestMode = false
		bm.EnableOpLog = false
	}()

	base, err := bm.GetBase(op_log_uuid, false)
	if err != nil {
		t.Errorf("failed to get base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Errorf("failed to get table: %v", err)
		t.FailNow()
	}

	testAddRowWithoutMerge(t, table.Id, handler)
	testDelRowWithoutMerge(t, table.Id, handler)
}

func testAddRowWithoutMerge(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody1 := service.TestQueryBody{
		Sql: "INSERT INTO Table1(`名称`) VALUES ('row1'),('row2')",
	}

	bm.TestOpLogWg.Add(1)
	req, _ := json.Marshal(reqBody1)
	apitest.New("insert-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	addOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.AddRowsOP, addOp.OpType)
	assert.EqualValues(t, "test@auth.local", addOp.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(addOp.Operation), &batchRow)

	assert.EqualValues(t, tableId, batchRow["table_id"])
	assert.EqualValues(t, float64(2), batchRow["count"])
}

func testDelRowWithoutMerge(t *testing.T, tableId string, handler *mux.Router) {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + op_log_uuid + `/sql/`
	tokenStr, _ := createTokenStr(op_log_uuid, false)

	reqBody1 := service.TestQueryBody{
		Sql: "DELETE FROM Table1 WHERE `名称` IN ('row1','row2')",
	}

	bm.TestOpLogWg.Add(1)
	req, _ := json.Marshal(reqBody1)
	apitest.New("insert-two-row").
		Handler(handler).
		Post(url).
		Body(string(req)).
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End()

	bm.TestOpLogWg.Wait()

	logs, err := bm.QueryOpLogs(context.Background(), op_log_uuid, 0, 0)
	assert.Nil(t, err)

	delOp := logs[len(logs)-1]
	assert.EqualValues(t, bm.DeleteRowsOP, delOp.OpType)
	assert.EqualValues(t, "test@auth.local", delOp.Author)

	var batchRow map[string]interface{}
	_ = json.Unmarshal([]byte(delOp.Operation), &batchRow)

	assert.EqualValues(t, tableId, batchRow["table_id"])
	assert.EqualValues(t, "row1", batchRow["row_datas"].([]interface{})[0].(map[string]interface{})["0000"])
	assert.EqualValues(t, "row2", batchRow["row_datas"].([]interface{})[1].(map[string]interface{})["0000"])
}
