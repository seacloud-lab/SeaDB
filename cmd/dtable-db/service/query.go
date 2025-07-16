package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	urlpkg "net/url"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/etcd"
	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker"
	"github.com/seafileltd/dtable-db/engine/execute"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	"github.com/seafileltd/dtable-db/engine/parser/ast"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/db"
	"github.com/seafileltd/dtable-db/utils"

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
	Results    json.RawMessage         `json:"results"`
	Metadata   []sqltypes.OutputColumn `json:"metadata"`
	IsJoinStmt bool                    `json:"is_join_stmt"`
}

func queryBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	onlySelect := false
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user, err := tokenVerifier.Verify(jwtToken, uuid)
	defer func() { logAccessInfo(start, r, user, uuid, info, requestStatus) }()
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	if user.IsDBAdmin {
		onlySelect = true
	}
	if !user.ReadWrite {
		onlySelect = true
	}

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
	if err := json.Unmarshal(body, &queryReq); err != nil {
		queryRes.ErrorMsg = "invalid http body: failed to parse json"
		msg, _ := json.Marshal(queryRes)
		return &appError{
			Error:   err,
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	if queryReq.Sql == "" {
		queryRes.ErrorMsg = "invalid http body: missing sql payload"
		msg, _ := json.Marshal(queryRes)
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
	bases, redirect, err := openAllBases(baseIDMap)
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
	if redirect {
		return redirectRequest(rsp, r)
	}
	var (
		meta *sqltypes.OutputMetadata
		data []byte
	)
	meta, data, redirect, err = RunQuery(r.Context(), bases, jwtToken, user.UserName, &queryReq, onlySelect, nil)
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
			errors.Is(err, optimizer.ErrCheckFailure):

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
		default:
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}
	}

	if redirect {
		return redirectRequest(rsp, r)
	}

	writeResponse(rsp, true, meta, data)

	requestStatus = RequestStatusSuccess
	return nil
}

func queryMultiBasesCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	onlySelect := false
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user, err := tokenVerifier.Verify(jwtToken, "")
	defer func() { logAccessInfo(start, r, user, "", info, requestStatus) }()
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	if user.IsDBAdmin {
		onlySelect = true
	}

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
	if err := json.Unmarshal(body, &queryReq); err != nil {
		queryRes.ErrorMsg = "invalid http body: failed to parse json"
		msg, _ := json.Marshal(queryRes)
		return &appError{
			Error:   err,
			Message: string(msg),
			Code:    http.StatusBadRequest,
		}
	}
	if queryReq.Sql == "" {
		queryRes.ErrorMsg = "invalid http body: missing sql payload"
		msg, _ := json.Marshal(queryRes)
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

	baseIDMap, err := optimizer.CheckRefBaseList(node, user.BaseIDs)
	if err != nil {
		return &appError{
			Message: "sql statement contains inaccessible base",
			Code:    http.StatusForbidden,
		}
	}

	bases, redirect, err := openAllBases(baseIDMap)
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
	if redirect {
		return redirectRequest(rsp, r)
	}

	meta, data, redirect, err := RunQuery(r.Context(), bases, jwtToken, user.UserName, &queryReq, onlySelect, nil)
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
		default:
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}
	}
	if redirect {
		return redirectRequest(rsp, r)
	}

	writeResponse(rsp, true, meta, data)

	requestStatus = RequestStatusSuccess
	return nil
}

// openAllBases opens all kvbase in order of baseID.
func openAllBases(baseIDMap map[string]struct{}) (*optimizer.Bases, bool, error) {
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
			if errors.Is(err, basemanager.ErrNeedRedirectLeader) {
				return bases, true, nil
			}

			return bases, false, err
		}
	}

	return bases, false, nil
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
			kvBase.Close(false)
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
func RunQuery(ctx context.Context, bases *optimizer.Bases, token, uid string, req *QueryRequest, onlySelect bool, tx db.Txn) (meta *sqltypes.OutputMetadata, bts []byte, rediriect bool, err error) {
	node := req.Node

	// Checking for partition lock is skipped for SELECT queries, even if
	// the base may be updated by tryUpdateBaseMetadata() function in
	// basemanager.GetBase(). This is because those metadata will be
	// updated again after partition migration, and we anticipate no
	// observable data loss in this case.

	insertStmt, _ := node.(*ast.InsertStmt)
	updateStmt, _ := node.(*ast.UpdateStmt)
	deleteStmt, _ := node.(*ast.DeleteStmt)
	if insertStmt != nil || updateStmt != nil || deleteStmt != nil {
		var uuid string
		for _, base := range bases.KV {
			uuid = base.ID
			break
		}

		if !replica.AmLeader() {
			return nil, nil, true, nil
		}

		kvBase := bases.KV[uuid]

		if insertStmt != nil {
			inFlightRequestNum.WithLabelValues("sql insert", "POST").Inc()
			defer func() {
				inFlightRequestNum.WithLabelValues("sql insert", "POST").Dec()
			}()
			if onlySelect {
				return nil, nil, false, ErrInsertPermissionDenied
			}
			if kvBase == nil {
				err := fmt.Errorf("base %s not found: %w", uuid, ErrInsertBaseNotExist)
				return nil, nil, false, err
			}
			err = runInsert(ctx, kvBase, insertStmt, req.Params, token, uid, tx)
			if err != nil {
				return nil, nil, false, err
			}
			return new(sqltypes.OutputMetadata), nil, false, nil
		} else if updateStmt != nil {
			inFlightRequestNum.WithLabelValues("sql update", "POST").Inc()
			defer func() {
				inFlightRequestNum.WithLabelValues("sql update", "POST").Dec()
			}()

			if onlySelect {
				return nil, nil, false, ErrUpdatePermissionDenied
			}
			err = runUpdate(ctx, kvBase, updateStmt, req.Params, token, uid, tx)
			if err != nil {
				return nil, nil, false, err
			}
			return new(sqltypes.OutputMetadata), nil, false, nil
		} else if deleteStmt != nil {
			inFlightRequestNum.WithLabelValues("sql delete", "POST").Inc()
			defer func() {
				inFlightRequestNum.WithLabelValues("sql delete", "POST").Dec()
			}()
			if onlySelect {
				return nil, nil, false, ErrDeletePermissionDenied
			}
			err = runDelete(ctx, kvBase, deleteStmt, req.Params, token, tx)
			if err != nil {
				return nil, nil, false, err
			}
			return new(sqltypes.OutputMetadata), nil, false, nil
		}
	}

	var (
		wg      sync.WaitGroup
		plan    *execute.ExecPlanNode
		flags   = optimizer.Flags{ConvertKeys: req.ConvertKeys, ConvertLink: req.convertLink, ConvertDate: req.convertDateColumn}
		sqlType = "sql select"
	)
	switch x := node.(type) {
	case *ast.SelectStmt:
		meta, plan, err = optimizer.OptimizeSelectStmt(ctx, &wg, x, req.Params, bases, flags, tx)
	case *ast.ExplainStmt:
		meta, plan, err = optimizer.OptimizeExplainStmt(ctx, &wg, x, req.Params, bases, flags)
	default:
		err = fmt.Errorf("unsupported statement %T", node)
	}
	if err != nil {
		return nil, nil, false, err
	}

	execPlan := func() ([]byte, error) {
		op, err := execute.Execute(plan)
		if err != nil {
			return nil, err
		}
		data, err := execute.Output(op)
		if err != nil {
			return nil, err
		}

		wg.Wait()
		if err := execute.Error(ctx, plan); err != nil {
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
	return meta, data, false, err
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

func runInsert(ctx context.Context, kvBase *basemanager.Base, stmt *ast.InsertStmt, params []interface{}, token, uid string, tx db.Txn) error {
	wg, err := partition.CheckPartitionLock(kvBase.ID)
	if err != nil {
		return fmt.Errorf("failed to check partition lock: %w", err)
	} else if wg != nil {
		defer wg.Done()
	}

	var queryWg sync.WaitGroup
	plan, err := optimizer.OptimizeInsertStmt(ctx, &queryWg, stmt, params, kvBase, true, uid, token, tx)
	if err != nil {
		return err
	}

	plan.Op.Start()

	queryWg.Wait()
	if err := plan.Op.Error(); err != nil {
		return err
	}
	if tx == nil {
		tableName := stmt.Table.Name.Name
		metabase.UpdateBaseStats(kvBase.ID, tableName)
	}

	return nil
}

func runUpdate(ctx context.Context, kvBase *basemanager.Base, stmt *ast.UpdateStmt, params []interface{}, token, uid string, tx db.Txn) error {
	if kvBase != nil {
		wg, err := partition.CheckPartitionLock(kvBase.ID)
		if err != nil {
			return fmt.Errorf("failed to check partition lock: %w", err)
		} else if wg != nil {
			defer wg.Done()
		}
	}

	var queryWg sync.WaitGroup
	plan, err := optimizer.OptimizeUpdateStmt(ctx, &queryWg, stmt, params, kvBase, uid, token, tx)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	queryWg.Wait()
	if err := execute.Error(ctx, plan); err != nil {
		return err
	}

	return nil
}

func runDelete(ctx context.Context, kvBase *basemanager.Base, stmt *ast.DeleteStmt, params []interface{}, token string, tx db.Txn) error {
	if kvBase != nil {
		wg, err := partition.CheckPartitionLock(kvBase.ID)
		if err != nil {
			return fmt.Errorf("failed to check partition lock: %w", err)
		} else if wg != nil {
			defer wg.Done()
		}
	}

	var queryWg sync.WaitGroup
	plan, err := optimizer.OptimizeDeleteStmt(ctx, &queryWg, stmt, params, kvBase, token, tx)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	queryWg.Wait()
	if err := execute.Error(ctx, plan); err != nil {
		return err
	}
	if kvBase != nil && tx == nil {
		tableName := stmt.Table.Name.Name
		err = metabase.UpdateBaseStats(kvBase.ID, tableName)
		if err != nil {
			return fmt.Errorf("failed to update base stats for table %s in base %s: %w", tableName, kvBase.ID, err)
		}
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
			Message: "invalid token",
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
			Message: "invalid token",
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
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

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
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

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
	Columns []string `json:"columns"`
}

type AddIndexResponse struct {
	Success bool   `json:"success"`
	TaskID  string `json:"task_id"`
}

func addIndexCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	req := AddIndexRequest{}
	rsp := AddIndexResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = json.Unmarshal(body, &req)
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

	taskID, err := addIndex(uuid, jwtToken, req.TableID, req.Columns)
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

func addIndex(uuid, token, tableID string, columnNames []string) (string, error) {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return "", fmt.Errorf("failed to get kv base %s: %w", uuid, err)
	}
	defer kvBase.Close(false)

	_, err = kvBase.GetTableByID(tableID, false, nil)
	if errors.Is(err, basemanager.ErrTableNotExist) {
		return "", fmt.Errorf("the table id %q is not exist: %w", tableID, err)
	} else if err != nil {
		return "", fmt.Errorf("failed to get table %s from kv base %s: %w", tableID, uuid, err)
	}

	task := worker.NewIndexTask(token, uuid, tableID, columnNames)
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

	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	req := DelIndexRequest{}
	rsp := DelIndexResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = json.Unmarshal(body, &req)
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

	err = deleteIndex(uuid, req.TableID, req.IndexID)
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

func deleteIndex(uuid, tableID string, indexID string) error {
	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s in basemanager: %w", uuid, err)
	}
	defer base.Close(false)
	wg, err := partition.CheckPartitionLock(uuid)
	if err != nil {
		return fmt.Errorf("failed to check partition lock: %w", err)
	} else if wg != nil {
		defer wg.Done()
	}

	table, err := base.GetTableByID(tableID, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s from bm base %s: %w", tableID, uuid, err)
	}

	err = table.DeleteIndex(indexID)
	if err != nil {
		return fmt.Errorf("failed to delete index: %w", err)
	}

	return nil
}

type MetricsInfo struct {
	NumberOfRequest        int   `json:"request_count"`
	SizeOfDtableCache      int64 `json:"dtable_cache_size"`
	BaseCountInDtableCache int   `json:"dtable_cache_base_count"`
	BaseCountInKeyValue    int   `json:"key_value_cache_base_count"`
	NumberOfOlapRequest    int64 `json:"olap_request_count"`
	NumberOfIndexAdding    int64 `json:"index_adding_count"`
	IsBackingUp            bool  `json:"is_backing_up"`
	IsCleaningBase         bool  `json:"is_cleaning_base"`
}

func metricsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	metricsResp := new(MetricsInfo)
	metricsResp.NumberOfRequest = len(reqInfoData.Data)
	metricsResp.BaseCountInKeyValue = basemanager.GetOpenedBaseCount()
	metricsResp.NumberOfOlapRequest = olapReqCount
	metricsResp.NumberOfIndexAdding = basemanager.GetIndexAddingCount()
	metricsResp.IsBackingUp = basemanager.IsBackingUp()
	metricsResp.IsCleaningBase = basemanager.IsCleaningBase()

	rsp.Write(encodeJSON(metricsResp))

	return nil
}

func QueryOpLogsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	pageStr := r.URL.Query().Get("page")
	page := int64(1)
	if pageStr != "" {
		page, _ = strconv.ParseInt(pageStr, 10, 64)
	}
	perPageStr := r.URL.Query().Get("per_page")
	perPage := int64(100)
	if perPageStr != "" {
		perPage, _ = strconv.ParseInt(perPageStr, 10, 64)
	}
	res, err := basemanager.QueryOpLogs(r.Context(), uuid, int(page), int(perPage))
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	_, _ = rsp.Write(encodeJSON(res))
	return nil
}

func RestoreOpCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	uuid := mux.Vars(r)["dtable-uuid"]
	opIdStr := mux.Vars(r)["op-id"]
	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user, err := tokenVerifier.Verify(jwtToken, uuid)
	defer func() { logAccessInfo(start, r, user, uuid, info, requestStatus) }()
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	opId, err := strconv.ParseInt(opIdStr, 10, 64)
	if err != nil {
		return &appError{
			Message: "invalid op-id",
			Code:    http.StatusBadRequest,
		}
	}
	var kvBase *basemanager.Base

	kvBase, err = basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Message: "kv base not found",
				Code:    http.StatusNotFound,
			}
		}
		if errors.Is(err, basemanager.ErrNeedRedirectLeader) {
			return redirectRequest(rsp, r)
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	} else {
		defer kvBase.Close(false)
		wg, err := partition.CheckPartitionLock(uuid)
		if err != nil {
			err := fmt.Errorf("failed to check partition lock: %w", err)
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		} else if wg != nil {
			defer wg.Done()
		}
	}
	err = basemanager.RestoreOp(r.Context(), opId, kvBase)
	if err != nil {
		if errors.Is(err, basemanager.ErrOpNotFound) {
			return &appError{
				Message: err.Error(),
				Code:    http.StatusNotFound,
			}
		}
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	_, _ = rsp.Write(encodeJSON(map[string]bool{"success": true}))

	requestStatus = RequestStatusSuccess
	return nil
}

func redirectRequest(writer http.ResponseWriter, request *http.Request) *appError {
	urlStr, err := getLeaderUrl()
	if err != nil {
		return &appError{
			Error:   fmt.Errorf("redirect request error: %w", err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	log.Debugf("redirect request: [%s]%s to leader host: %s", request.Method, request.RequestURI, urlStr)
	http.Redirect(writer, request, urlStr, http.StatusFound)
	return nil
}

func getLeaderUrl() (string, error) {
	group, err := etcd.GetDataGroup(context.Background(), option.Cluster.DataGroupID)
	if err != nil {
		return "", fmt.Errorf("get leader url error: %w", err)
	}
	if !group.Replicated {
		return "", fmt.Errorf("get leader url error: group replicated is %v", group.Replicated)
	}

	leaderId := replica.GetLeader()

	_, ok := group.AccessHosts[int(leaderId)]
	if leaderId < 1 || !ok {
		return "", fmt.Errorf("get leader url error: leaderId is %d, but peers from etcd is: %v", leaderId, group.AccessHosts)
	}

	addr := group.AccessHosts[int(leaderId)]
	host := net.JoinHostPort(addr, strconv.Itoa(int(option.General.Port)))
	url := &urlpkg.URL{Scheme: "http", Host: host}

	return url.String(), nil
}
