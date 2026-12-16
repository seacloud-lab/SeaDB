package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

const maxSqlSize = 1024 * 1024

var (
	ErrSqlSizeTooBig          = errors.New("the query sql size is too big, the limit is 1MB")
	ErrInsertPermissionDenied = errors.New("select only permission can not insert")
	ErrUpdatePermissionDenied = errors.New("select only permission can not update")
	ErrDeletePermissionDenied = errors.New("select only permission can not delete")
	ErrInsertBaseNotExist     = errors.New("insert on non-existent base")
	ErrTablePermissionDenied  = errors.New("no permission to access table")
)

type QueryRequest struct {
	Sql               string        `json:"sql"`
	Params            []interface{} `json:"parameters"`
	ConvertKeys       bool          `json:"convert_keys"`
	ServerOnly        bool          `json:"server_only"`
	UnarchivedOnly    bool          `json:"unarchived_only"`
	convertLink       bool
	convertDateColumn bool
	Node              ast.Node
}

// queryResponse will be replied only in an HTTP 200 OK message.
type queryResponse struct {
	Success    bool                    `json:"success"`
	ErrorMsg   string                  `json:"error_message"`
	Results    sonic.NoCopyRawMessage  `json:"results"`
	Metadata   []sqltypes.OutputColumn `json:"metadata"`
	IsJoinStmt bool                    `json:"is_join_stmt"`
}

func queryBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	defer func() { logAccessInfo(start, r, user, uuid, info, requestStatus) }()

	queryReq := QueryRequest{}
	queryRes := queryResponse{
		Results:  []byte("[]"),
		Metadata: []sqltypes.OutputColumn{},
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if err := sonic.Unmarshal(body, &queryReq); err != nil {
		queryRes.ErrorMsg = "invalid http body: failed to parse json"
		msg, _ := sonic.Marshal(queryRes)
		return &appError{
			Error:   err,
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	if queryReq.Sql == "" {
		queryRes.ErrorMsg = "invalid http body: missing sql payload"
		msg, _ := sonic.Marshal(queryRes)
		return &appError{
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	runes := []rune(queryReq.Sql)
	if len(runes) > 1000 {
		info += "[" + string(runes[:1000]) + "(truncated)]"
	} else {
		info += "[" + queryReq.Sql + "]"
	}

	err = reqInfoFromContext(user.UserName, uuid, info, r)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "request info from context",
			Code:    http.StatusInternalServerError,
		}
	}

	if len(queryReq.Sql) > maxSqlSize {
		return &appError{
			Error:   ErrSqlSizeTooBig,
			Message: "sql exceed the limit 1MB",
			Code:    http.StatusBadRequest,
		}
	}

	node, err := parser.Parse(queryReq.Sql)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	queryReq.Node = node

	baseIDMap := make(map[string]struct{})
	baseIDMap[uuid] = struct{}{}
	bases, err := openAllBases(baseIDMap)
	defer func() {
		closeAllBases(bases)
	}()
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	var (
		meta *sqltypes.OutputMetadata
		data []byte
	)
	meta, data, err = RunQuery(r.Context(), bases, "", user.UserName, &queryReq, false, nil)
	if err != nil {
		switch {
		case
			errors.Is(err, ErrInsertPermissionDenied),
			errors.Is(err, ErrUpdatePermissionDenied),
			errors.Is(err, ErrDeletePermissionDenied):
			return &appError{
				Message: err.Error(),
				Code:    http.StatusForbidden,
			}
		case
			errors.Is(err, ErrInsertBaseNotExist),
			errors.Is(err, optimizer.ErrCheckFailure),
			errors.Is(err, basemanager.ErrMetadataManagedByTemplate):

			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, optimizer.ErrExecCostExceeded):

			var e *optimizer.PlanError
			if errors.As(err, &e) {
				log.Infof("failed to run query %q in base %s by user %s: %v\n%s", queryReq.Sql, uuid, user.UserName, err, e.Explain)
			}
			return &appError{
				Message: "execution cost exceeded",
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.Canceled):
			requestStatus = RequestStatusCanceled
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.DeadlineExceeded):
			requestStatus = RequestStatusTimeout
			return &appError{
				Message: err.Error(),
				Code:    http.StatusRequestTimeout,
			}
		case kv.IsTxConflict(err):
			return &appError{
				Message: "conflict with another transaction",
				Code:    http.StatusConflict,
			}
		case errors.Is(err, optimizer.ErrTablePermissionDenied):
			return &appError{
				Message: "permission denied",
				Code:    http.StatusForbidden,
			}
		default:
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}
	}

	writeResponse(rsp, true, meta, data)

	requestStatus = RequestStatusSuccess
	return nil
}

func queryMultiBasesCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	defer func() { logAccessInfo(start, r, user, "", info, requestStatus) }()

	queryReq := QueryRequest{}
	queryRes := queryResponse{
		Results:  []byte("[]"),
		Metadata: []sqltypes.OutputColumn{},
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if err := sonic.Unmarshal(body, &queryReq); err != nil {
		queryRes.ErrorMsg = "invalid http body: failed to parse json"
		msg, _ := sonic.Marshal(queryRes)
		return &appError{
			Error:   err,
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	if queryReq.Sql == "" {
		queryRes.ErrorMsg = "invalid http body: missing sql payload"
		msg, _ := sonic.Marshal(queryRes)
		return &appError{
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	info += "[" + queryReq.Sql + "]"

	err = reqInfoFromContext(user.UserName, "", info, r)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "request info from context",
			Code:    http.StatusInternalServerError,
		}
	}

	if len(queryReq.Sql) > maxSqlSize {
		return &appError{
			Error:   ErrSqlSizeTooBig,
			Message: "sql exceed the limit 1MB",
			Code:    http.StatusBadRequest,
		}
	}

	node, err := parser.Parse(queryReq.Sql)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	queryReq.Node = node

	if isDDLStatement(node) {
		return &appError{
			Message: "DDL statements are not supported in multi-base query",
			Code:    http.StatusBadRequest,
		}
	}

	baseIDMap, err := optimizer.CheckRefBaseList(node, user.BaseIDs)
	if err != nil {
		return &appError{
			Message: "sql statement contains inaccessible base",
			Code:    http.StatusForbidden,
		}
	}

	bases, err := openAllBases(baseIDMap)
	defer closeAllBases(bases)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	meta, data, err := RunQuery(r.Context(), bases, "", user.UserName, &queryReq, false, nil)
	if err != nil {
		switch {
		case
			errors.Is(err, ErrInsertPermissionDenied),
			errors.Is(err, ErrUpdatePermissionDenied),
			errors.Is(err, ErrDeletePermissionDenied),
			errors.Is(err, ErrInsertBaseNotExist),
			errors.Is(err, optimizer.ErrCheckFailure):

			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, optimizer.ErrExecCostExceeded):

			var e *optimizer.PlanError
			if errors.As(err, &e) {
				log.Infof("failed to run query %q in multi bases by user %s: %v\n%s", queryReq.Sql, user.UserName, err, e.Explain)
			}
			return &appError{
				Message: "execution cost exceeded",
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.Canceled):
			requestStatus = RequestStatusCanceled
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.DeadlineExceeded):
			requestStatus = RequestStatusTimeout
			return &appError{
				Message: err.Error(),
				Code:    http.StatusRequestTimeout,
			}
		default:
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}
	}

	writeResponse(rsp, true, meta, data)

	requestStatus = RequestStatusSuccess
	return nil
}

// openAllBases opens all kvbase in order of baseID.
func openAllBases(baseIDMap map[string]struct{}) (*optimizer.Bases, error) {
	bases := optimizer.NewBases()

	baseIDs := make([]string, len(baseIDMap))
	i := 0
	for id := range baseIDMap {
		baseIDs[i] = id
		i++
	}
	sort.Strings(baseIDs)

	for _, id := range baseIDs {
		kvBase, err := openOneBase(id)
		bases.KV[id] = kvBase
		if err != nil {
			return bases, err
		}
	}

	return bases, nil
}

func openOneBase(uuid string) (*basemanager.Base, error) {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return nil, err
	}
	return kvBase, nil
}

func closeAllBases(bases *optimizer.Bases) {
	if bases == nil {
		return
	}
	for _, kvBase := range bases.KV {
		if kvBase != nil {
			kvBase.Close()
		}
	}
}

func writeResponse(writer http.ResponseWriter, success bool, meta *sqltypes.OutputMetadata, data []byte) {
	var buf bytes.Buffer
	buf.WriteString("{\"error_message\":\"\",")
	buf.WriteString(fmt.Sprintf("\"success\":%t,", success))
	buf.WriteString("\"metadata\":")
	buf.Write(encodeJSON(meta.Columns))
	buf.WriteString(",\"is_join_stmt\":")
	buf.Write(encodeJSON(meta.IsJoinStmt))
	buf.WriteString(",\"results\":")
	writer.Write(buf.Bytes())
	if len(data) > 0 {
		writer.Write(data)
	} else {
		writer.Write([]byte("null"))
	}

	writer.Write([]byte("}"))
}

// RunQuery
// If the given tx is not nil, all changes won't commit immediately.
// This is only the case when this method is called in a SQL transaction.
func RunQuery(ctx context.Context, bases *optimizer.Bases, token, uid string, req *QueryRequest, onlySelect bool, tx kv.Txn) (meta *sqltypes.OutputMetadata, bts []byte, err error) {
	if isDDLStatement(req.Node) {
		return runDDL(ctx, bases, req.Node, onlySelect, tx)
	}
	switch req.Node.(type) {
	case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt:
		return runDML(ctx, bases, token, uid, req, onlySelect, tx)
	default:
		return runSelect(ctx, bases, req, tx)
	}
}

func runDML(ctx context.Context, bases *optimizer.Bases, token, uid string, req *QueryRequest, onlySelect bool, tx kv.Txn) (*sqltypes.OutputMetadata, []byte, error) {
	var uuid string
	for _, base := range bases.KV {
		uuid = base.ID
		break
	}
	kvBase := bases.KV[uuid]

	switch stmt := req.Node.(type) {
	case *ast.InsertStmt:
		sqlType := "sql insert"
		if stmt.Replace {
			sqlType = "sql replace"
		}
		inFlightRequestNum.WithLabelValues(sqlType, "POST").Inc()
		defer inFlightRequestNum.WithLabelValues(sqlType, "POST").Dec()

		if onlySelect {
			return nil, nil, ErrInsertPermissionDenied
		}
		if kvBase == nil {
			return nil, nil, fmt.Errorf("base %s not found: %w", uuid, ErrInsertBaseNotExist)
		}
		if err := runInsert(ctx, kvBase, stmt, req.Params, token, uid, tx); err != nil {
			return nil, nil, err
		}
	case *ast.UpdateStmt:
		inFlightRequestNum.WithLabelValues("sql update", "POST").Inc()
		defer inFlightRequestNum.WithLabelValues("sql update", "POST").Dec()

		if onlySelect {
			return nil, nil, ErrUpdatePermissionDenied
		}
		if err := runUpdate(ctx, kvBase, stmt, req.Params, token, uid, tx); err != nil {
			return nil, nil, err
		}
	case *ast.DeleteStmt:
		inFlightRequestNum.WithLabelValues("sql delete", "POST").Inc()
		defer inFlightRequestNum.WithLabelValues("sql delete", "POST").Dec()

		if onlySelect {
			return nil, nil, ErrDeletePermissionDenied
		}
		if err := runDelete(ctx, kvBase, stmt, req.Params, token, tx); err != nil {
			return nil, nil, err
		}
	default:
		return nil, nil, fmt.Errorf("unsupported DML statement %T", req.Node)
	}
	return new(sqltypes.OutputMetadata), nil, nil
}

func runDDL(ctx context.Context, bases *optimizer.Bases, node ast.Node, onlySelect bool, tx kv.Txn) (*sqltypes.OutputMetadata, []byte, error) {
	if tx != nil {
		return nil, nil, newDDLCheckError("DDL statements are not allowed in a transaction")
	}
	if onlySelect {
		return nil, nil, newDDLCheckError("DDL statements are not allowed in a read-only query")
	}

	var kvBase *basemanager.Base
	for _, base := range bases.KV {
		kvBase = base
		break
	}
	if kvBase == nil {
		return nil, nil, fmt.Errorf("no base resolved for DDL statement: %w", ErrInsertBaseNotExist)
	}
	data, err := handleDDL(ctx, kvBase, node)
	if err != nil {
		return nil, nil, err
	}
	syncTemplateVersionAndScheduleUpgrade(ctx, kvBase)
	return new(sqltypes.OutputMetadata), data, nil
}

func runSelect(ctx context.Context, bases *optimizer.Bases, req *QueryRequest, tx kv.Txn) (meta *sqltypes.OutputMetadata, bts []byte, err error) {
	var (
		plan    *execute.ExecPlanNode
		flags   = optimizer.Flags{ConvertKeys: req.ConvertKeys, ConvertLink: req.convertLink, ConvertDate: req.convertDateColumn}
		sqlType = "sql select"
	)
	switch x := req.Node.(type) {
	case *ast.SelectStmt:
		meta, plan, err = optimizer.OptimizeSelectStmt(ctx, x, req.Params, bases, flags, tx)
	case *ast.ExplainStmt:
		meta, plan, err = optimizer.OptimizeExplainStmt(ctx, x, req.Params, bases, flags)
	default:
		err = fmt.Errorf("unsupported statement %T", req.Node)
	}
	if err != nil {
		return nil, nil, err
	}
	defer optimizer.ReleaseHashJoinMemory(plan.MemSize)

	execPlan := func() ([]byte, error) {
		data, err := execute.Execute(plan)
		if err != nil {
			return nil, err
		}
		return data, nil
	}

	if hasJoinOp(plan) {
		sqlType = "sql join"
	}
	inFlightRequestNum.WithLabelValues(sqlType, "POST").Inc()
	defer func() {
		inFlightRequestNum.WithLabelValues(sqlType, "POST").Dec()
	}()

	data, err := execPlan()
	return meta, data, err
}

func hasJoinOp(plan *execute.ExecPlanNode) bool {
	if plan == nil {
		return false
	}
	for _, child := range plan.Children {
		_, ok := child.Op.(*execute.LoopJoinOp)
		if ok {
			return true
		}
		_, ok = child.Op.(*execute.MergeJoinOp)
		if ok {
			return true
		}
		if hasJoinOp(child) {
			return true
		}
	}
	return false
}

func runInsert(ctx context.Context, kvBase *basemanager.Base, stmt *ast.InsertStmt, params []interface{}, token, uid string, tx kv.Txn) error {
	table, err := kvBase.GetTableByName(stmt.Table.Name.Name, false, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}
	// Lock the target table's DML log before planning and hold it through writing.
	dmlLog := kvBase.GetDMLLog(table.Id)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	// Update table cache after lock DMLLog
	table, err = kvBase.GetTableByName(stmt.Table.Name.Name, true, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}

	events := []string{automationInsert}
	if stmt.Replace {
		events = append(events, automationUpdate)
	}
	ctx, bindObserver := prepareSQLAutomationObserver(ctx, table, events...)
	plan, err := optimizer.OptimizeInsertStmt(ctx, stmt, params, kvBase, true, uid, token, tx)
	if err != nil {
		return err
	}
	if bindObserver != nil {
		bindObserver()
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	return nil
}

func runUpdate(ctx context.Context, kvBase *basemanager.Base, stmt *ast.UpdateStmt, params []interface{}, token, uid string, tx kv.Txn) error {
	table, err := kvBase.GetTableByName(stmt.Table.Name.Name, false, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}
	// Lock the target table's DML log before planning and hold it through writing.
	dmlLog := kvBase.GetDMLLog(table.Id)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	// Update table cache after lock DMLLog
	table, err = kvBase.GetTableByName(stmt.Table.Name.Name, true, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}

	ctx, bindObserver := prepareSQLAutomationObserver(ctx, table, automationUpdate)
	plan, err := optimizer.OptimizeUpdateStmt(ctx, stmt, params, kvBase, uid, token, tx)
	if err != nil {
		return err
	}
	defer optimizer.ReleaseHashJoinMemory(plan.MemSize)
	if bindObserver != nil {
		bindObserver()
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	return nil
}

func runDelete(ctx context.Context, kvBase *basemanager.Base, stmt *ast.DeleteStmt, params []interface{}, token string, tx kv.Txn) error {
	table, err := kvBase.GetTableByName(stmt.Table.Name.Name, false, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}
	// Lock the target table's DML log before planning and hold it through writing.
	dmlLog := kvBase.GetDMLLog(table.Id)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	// Update table cache after lock DMLLog
	_, err = kvBase.GetTableByName(stmt.Table.Name.Name, true, tx)
	if err != nil {
		return optimizer.NewCheckError(err)
	}

	plan, err := optimizer.OptimizeDeleteStmt(ctx, stmt, params, kvBase, token, tx)
	if err != nil {
		return err
	}
	defer optimizer.ReleaseHashJoinMemory(plan.MemSize)

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	return nil
}

type RequestInfoResp struct {
	ReqId    string    `json:"request_id"`
	Uid      string    `json:"user_id"`
	Start    time.Time `json:"start"`
	DTableID string    `json:"dtable_id"`
	Info     string    `json:"info"`
	Duration float64   `json:"duration"`
}

type ReqInfoData struct {
	Data map[string]*utils.ReqInfo // key: request id
	mux  sync.RWMutex
}

func requestInfoCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	reqInfoResps := make([]RequestInfoResp, 0)

	reqInfoData.mux.RLock()
	for _, info := range reqInfoData.Data {
		reqInfoResp := RequestInfoResp{
			ReqId:    info.Id,
			Uid:      info.Uid,
			Start:    info.Start,
			DTableID: info.DTableID,
			Info:     info.Info,
			Duration: float64(time.Since(info.Start).Milliseconds()) / 1000,
		}

		reqInfoResps = append(reqInfoResps, reqInfoResp)
	}
	reqInfoData.mux.RUnlock()

	rsp.Write(encodeJSON(reqInfoResps))

	return nil
}

func stopRequestsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	v := r.URL.Query()
	requestID := v.Get("id")
	if requestID != "" {
		if info, ok := reqInfoData.Data[requestID]; ok {
			info.Cancel()
			log.Infof("request %s stopped by %s", requestID, user.UserName)
		}
	}

	return nil
}

type AddIndexTaskResponse struct {
	Status string `json:"status"`
}

func queryAddIndexTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	taskID := r.URL.Query().Get("task_id")
	uuid := mux.Vars(r)["dtable-uuid"]

	task := worker.GetIndexTask(uuid, taskID)
	if task == nil {
		return &appError{
			Code:    http.StatusNotFound,
			Message: "task not found",
		}
	}

	var rsp AddIndexTaskResponse
	rsp.Status = string(task.Status)
	w.Write(encodeJSON(rsp))
	return nil
}

func listAllIndexTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	tasks := worker.ListBaseIndexTasks(uuid)
	res := ListBaseIndexResponse{
		Tasks: make([]IndexTask, 0, len(tasks)),
	}
	for _, t := range tasks {
		res.Tasks = append(res.Tasks, IndexTask{
			TaskId:  t.ID,
			TableId: t.TableID,
			Columns: t.ColumnNames,
			Status:  string(t.Status),
		})
	}
	_, _ = w.Write(encodeJSON(res))
	return nil
}

type ListBaseIndexResponse struct {
	Tasks []IndexTask `json:"tasks"`
}

type IndexTask struct {
	TaskId  string   `json:"task_id"`
	TableId string   `json:"table_id"`
	Columns []string `json:"columns"`
	Status  string   `json:"status"`
}

type AddIndexRequest struct {
	TableID string   `json:"table_id"`
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Sync    bool     `json:"sync"`
	Unique  bool     `json:"unique"`
}

type AddIndexResponse struct {
	Success bool   `json:"success"`
	TaskID  string `json:"task_id"`
}

func addIndexCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	req := AddIndexRequest{}
	rsp := AddIndexResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = sonic.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if len(req.Columns) == 0 {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "the \"columns\" parameter should not be empty",
		}
	}
	if req.Name == "_pk" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "can't create index named _pk",
		}
	}
	// Duplicate column names are not allowed.
	cols := make(map[string]struct{})
	for _, col := range req.Columns {
		if _, ok := cols[col]; ok {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: fmt.Sprintf("duplicate column name %q", col),
			}
		}
		cols[col] = struct{}{}
	}

	taskID, err := addIndex(r.Context(), uuid, req.TableID, req.Columns, req.Sync, req.Unique, req.Name)
	if err != nil {
		switch {
		case errors.Is(err, basemanager.ErrBaseNotExist):
			return &appError{
				Code:    http.StatusNotFound,
				Message: "base not found in big data storage",
			}

		case errors.Is(err, basemanager.ErrTableNotExist):
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "table not found in big data storage",
			}
		case errors.Is(err, worker.ErrTaskAlreadyRunning):
			return &appError{
				Code:    http.StatusBadRequest,
				Message: err.Error(),
			}
		case errors.Is(err, basemanager.ErrIndexDuplicated),
			errors.Is(err, basemanager.ErrIndexNameDuplicated):
			return &appError{
				Code:    http.StatusBadRequest,
				Message: err.Error(),
			}
		case errors.Is(err, basemanager.ErrExplicitTxnInProgress):
			return &appError{
				Code:    http.StatusConflict,
				Message: basemanager.ErrExplicitTxnInProgress.Error(),
			}
		case errors.Is(err, ErrTablePermissionDenied):
			return &appError{
				Code:    http.StatusForbidden,
				Message: "permission denied",
			}
		case errors.Is(err, basemanager.ErrMetadataManagedByTemplate):
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "base metadata is managed by template",
			}
		default:
			return &appError{
				Code:    http.StatusInternalServerError,
				Error:   err,
				Message: "internal server error",
			}
		}
	}

	rsp.Success = true
	rsp.TaskID = taskID
	w.Write(encodeJSON(rsp))
	return nil
}

func addIndex(ctx context.Context, uuid, tableID string, columnNames []string, isSync, unique bool, name string) (string, error) {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return "", fmt.Errorf("failed to get kv base %s: %w", uuid, err)
	}
	defer kvBase.Close()

	table, err := kvBase.GetTableByID(tableID, false, nil)
	if errors.Is(err, basemanager.ErrTableNotExist) {
		return "", fmt.Errorf("the table id %q is not exist: %w", tableID, err)
	} else if err != nil {
		return "", fmt.Errorf("failed to get table %s from kv base %s: %w", tableID, uuid, err)
	}

	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanManageTableSchema(table.Name) {
		return "", ErrTablePermissionDenied
	}

	if isSync {
		err := table.CreateIndexWithName(ctx, unique, columnNames, name)
		if err != nil {
			return "", fmt.Errorf("failed to create index: %w", err)
		}
		syncTemplateVersionAndScheduleUpgrade(ctx, kvBase)
		return "", nil
	}

	task := worker.NewIndexTask(uuid, tableID, columnNames, unique, name)
	err = worker.IndexBuilderPool.Enqueue(task)
	if err != nil {
		return "", err
	}

	return task.ID, nil
}

type DelIndexRequest struct {
	TableID string `json:"table_id"`
	IndexID string `json:"index_id"`
}

type DelIndexResponse struct {
	Success bool `json:"success"`
}

func deleteIndexCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	req := DelIndexRequest{}
	rsp := DelIndexResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = sonic.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	if req.IndexID == "_id" {
		return &appError{
			Message: "the index of \"_id\" column should not be deleted",
			Code:    http.StatusBadRequest,
		}
	}

	err = deleteIndex(r.Context(), uuid, req.TableID, req.IndexID)
	if err != nil {
		switch {
		case errors.Is(err, basemanager.ErrBaseNotExist):
			return &appError{
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}

		case errors.Is(err, basemanager.ErrTableNotExist):
			return &appError{
				Message: "table not found in big data storage",
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, ErrTablePermissionDenied):
			return &appError{
				Message: "permission denied",
				Code:    http.StatusForbidden,
			}

		case errors.Is(err, basemanager.ErrMetadataManagedByTemplate):
			return &appError{
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}

		default:
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	rsp.Success = true
	w.Write(encodeJSON(rsp))
	return nil
}

func deleteIndex(ctx context.Context, uuid, tableID string, indexID string) error {
	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s in basemanager: %w", uuid, err)
	}
	defer base.Close()

	table, err := base.GetTableByID(tableID, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s from bm base %s: %w", tableID, uuid, err)
	}

	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanManageTableSchema(table.Name) {
		return ErrTablePermissionDenied
	}

	err = table.DeleteIndex(indexID)
	if err != nil {
		return fmt.Errorf("failed to delete index: %w", err)
	}

	syncTemplateVersionAndScheduleUpgrade(ctx, base)

	return nil
}

type MetricsInfo struct {
	NumberOfRequest     int   `json:"request_count"`
	NumberOfIndexAdding int64 `json:"index_adding_count"`
	IsCleaningBase      bool  `json:"is_cleaning_base"`
}

func metricsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	metricsResp := new(MetricsInfo)
	metricsResp.NumberOfRequest = len(reqInfoData.Data)
	metricsResp.NumberOfIndexAdding = basemanager.GetIndexAddingCount()
	metricsResp.IsCleaningBase = basemanager.IsCleaningBase()

	rsp.Write(encodeJSON(metricsResp))

	return nil
}
