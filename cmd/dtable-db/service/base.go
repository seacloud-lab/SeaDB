package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	uuidPkg "github.com/google/uuid"
	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/kvstore"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
)

func statsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	statsInfo, err := metabase.StatsAllBases()
	if err != nil {
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := json.Marshal(statsInfo)
	if err != nil {
		err := fmt.Errorf("failed to convert stats info to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

func statsBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	queries := r.URL.Query()

	orderBy := queries.Get("order-by")
	asc, _ := strconv.ParseInt(queries.Get("asc"), 10, 64)
	offset, _ := strconv.ParseInt(queries.Get("offset"), 10, 64)
	limit, _ := strconv.ParseInt(queries.Get("limit"), 10, 64)

	bases, err := metabase.ListBases(orderBy, int(asc), int(offset), int(limit))
	if err != nil {
		err := fmt.Errorf("failed to list all bases: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := json.Marshal(bases)
	if err != nil {
		err := fmt.Errorf("failed to convert bases to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

func statsOneBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	info, err := metabase.StatsOneBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to stats base %s: %v", uuid, err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := json.Marshal(info)
	if err != nil {
		err := fmt.Errorf("failed to convert base info to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

type metadataResponse struct {
	Tables  []*bm.Table `json:"tables"`
	Storage int64       `json:"storage,string"`
}

func getMetadataCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)

	metadataRes, redirect, err := getTablesMetadata(uuid, jwtToken)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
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
		return redirectRequest(rsp, req)
	}

	data, _ := json.Marshal(metadataRes)
	rsp.Write(data)
	return nil
}

func getTablesMetadata(uuid, token string) (*metadataResponse, bool, error) {
	res := new(metadataResponse)

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrNeedRedirectLeader) {
			return nil, true, err
		}
		return nil, false, err
	}
	defer base.Close(false)
	res.Storage = base.Size()

	tx, err := base.NewReadTx()
	if err != nil {
		return nil, false, err
	}
	defer tx.Discard()
	tables, err := base.GetTables(tx)
	if err != nil {
		return nil, false, err
	}

	for _, t := range tables {
		if !t.IsDeleted {
			res.Tables = append(res.Tables, t)
		}
	}
	return res, false, nil
}

func deleteBaseCB(rsp http.ResponseWriter, req *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)
	user, err := tokenVerifier.Verify(jwtToken, uuid)
	defer func() { logAccessInfo(start, req, user, uuid, info, requestStatus) }()
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	wg, err := partition.CheckPartitionLock(uuid)
	if err != nil {
		err := fmt.Errorf("failed to check partition lock: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if wg != nil {
		defer wg.Done()
	}

	if !option.Raft.EnableReplica {
		return removeBaseLocal(rsp, uuid)
	}

	if !replica.AmLeader() {
		return redirectRequest(rsp, req)
	}

	err = replica.ProposeRemoveBase(uuid)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	err = metabase.RemoveBase(uuid)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	requestStatus = RequestStatusSuccess

	return nil
}

func removeBaseLocal(rsp http.ResponseWriter, uuid string) *appError {
	err := kvstore.RemoveKvStore(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete base %s: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	err = metabase.RemoveBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete record for base %s in metabase: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		rsp.WriteHeader(http.StatusOK)
		return nil
	}

	code, data, err := removeBackups(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete backups %s: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if code != http.StatusOK {
		err := fmt.Errorf("bad response for removing backups: %v", code)
		return &appError{Error: err, Message: string(data), Code: code}
	}
	rsp.Write(data)
	return nil
}

func createBaseCB(rsp http.ResponseWriter, req *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)
	user, err := tokenVerifier.Verify(jwtToken, uuid)
	defer func() { logAccessInfo(start, req, user, "", info, requestStatus) }()
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if !replica.AmLeader() {
		return redirectRequest(rsp, req)
	}

	var kvBase *bm.Base

	kvBase, err = bm.GetBase(uuid, false)
	if err == nil {
		defer kvBase.Close(false)
		return nil
	}
	if !errors.Is(err, bm.ErrBaseNotExist) {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	wg, err := partition.CheckPartitionLock(uuid)
	if err != nil {
		err := fmt.Errorf("failed to check partition lock: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if wg != nil {
		defer wg.Done()
	}

	kvBase, err = bm.GetBase(uuid, true)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close(false)

	requestStatus = RequestStatusSuccess

	return nil
}

func updateRowCountCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	user := req.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if !replica.AmLeader() {
		return redirectRequest(rsp, req)
	}

	query := req.URL.Query()
	tableName := query.Get("table_name")
	if tableName == "" {
		return &appError{
			Message: "table name is required",
			Code:    http.StatusBadRequest,
		}
	}
	// check base exists
	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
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
	defer base.Close(false)

	table, err := base.GetTableByName(tableName, false, nil)
	if err != nil {
		if errors.Is(err, bm.ErrTableNotExist) {
			return &appError{
				Message: "table not exist",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	// update row count
	err = table.ScanAndUpdateRowCount()
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	// update metabase
	err = metabase.UpdateBaseStatsSync(uuid, tableName)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	return nil
}

type FixTableResp struct {
	TaskId string `json:"task_id"`
}

func fixTableIndexTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	tableId := r.URL.Query().Get("table_id")
	if tableId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "table_id is required",
		}
	}
	justCheckStr := r.URL.Query().Get("just_check")
	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
				Code:    http.StatusNotFound,
				Message: "base not found",
			}
		}
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}
	defer kvBase.Close(false)

	_, err = kvBase.GetTableByID(tableId, false, nil)
	if err != nil {
		if errors.Is(err, bm.ErrTableNotExist) {
			return &appError{
				Message: "table not found",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}
	taskId := uuidPkg.NewString()
	t := &worker.FixIndexTask{
		BaseID:    uuid,
		TableId:   tableId,
		TaskId:    taskId,
		JustCheck: strings.ToLower(justCheckStr) == "true",
	}
	err = worker.FixIndexPool.Enqueue(t)
	if err != nil {
		if errors.Is(err, worker.ErrTaskAlreadyRunning) {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "the fix index task for the base is already running",
			}
		} else {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	w.Write(encodeJSON(FixTableResp{
		TaskId: taskId,
	}))
	return nil
}

type QueryFixTableResp struct {
	RowInfo   *bm.FixRowInfo `json:"row_info,omitempty"`
	Status    string         `json:"task_status"`
	JustCheck bool           `json:"just_check"`
}

func queryFixTableIndexTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	task_id := r.URL.Query().Get("task_id")
	uuid := mux.Vars(r)["dtable-uuid"]
	task, ok := worker.GetFixIndexTaskStatus(uuid, task_id)
	if !ok {
		return &appError{
			Message: "task not found, it may be expired",
			Code:    http.StatusNotFound,
		}
	}
	res := QueryFixTableResp{}
	res.Status = string(task.Status)
	res.RowInfo = task.RowInfo
	res.JustCheck = task.JustCheck

	bts, _ := json.Marshal(res)
	_, _ = w.Write(bts)
	return nil
}

type QueryFlattenTaskResponse struct {
	Status string `json:"status"`
}

func queryFlattenTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	taskID := r.URL.Query().Get("task_id")

	task, ok := worker.GetFlattenTask(uuid, taskID)
	if !ok {
		return &appError{
			Code:    http.StatusNotFound,
			Message: "task not found",
		}
	}

	rsp := QueryFlattenTaskResponse{
		Status: task.Status,
	}
	w.Write(encodeJSON(rsp))
	return nil
}

type FlattenBaseResponse struct {
	TaskID string `json:"task_id"`
}

func flattenBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	taskID, err := worker.AddFlattenTask(uuid)
	if errors.Is(err, worker.ErrTaskAlreadyRunning) {
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	} else if err != nil {
		err = fmt.Errorf("failed to add task: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp := FlattenBaseResponse{
		TaskID: taskID,
	}
	w.Write(encodeJSON(rsp))
	return nil
}

type VLogGCTaskResponse struct {
	Status string `json:"status"`
}

func vlogGCTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	uuid := mux.Vars(r)["dtable-uuid"]
	taskID := r.URL.Query().Get("task_id")

	task, ok := worker.GetVLogGCTask(uuid, taskID)
	if !ok {
		return &appError{
			Code:    http.StatusNotFound,
			Message: "task not found",
		}
	}

	rsp := VLogGCTaskResponse{
		Status: task.Status,
	}
	w.Write(encodeJSON(rsp))
	return nil
}

type VLogGCResponse struct {
	TaskID string `json:"task_id"`
}

func vlogGCCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}

	uuid := mux.Vars(r)["dtable-uuid"]

	taskID, err := worker.AddVLogGCTask(uuid)
	if errors.Is(err, worker.ErrTaskAlreadyRunning) {
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	} else if err != nil {
		err = fmt.Errorf("failed to add task: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp := VLogGCResponse{
		TaskID: taskID,
	}
	w.Write(encodeJSON(rsp))
	return nil
}
