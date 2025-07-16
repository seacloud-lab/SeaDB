package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
)

var (
	ErrBaseExists = errors.New("base already exists")
)

func listBackedUpBasesCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	url := fmt.Sprintf("%s/backed-up-bases?%s", option.Backup.DtableStorageServerUrl, r.URL.Query().Encode())
	code, data, err := utils.HttpCommon(http.MethodGet, url, nil, nil)
	if err != nil {
		err := fmt.Errorf("failed to list backed up bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if code != http.StatusOK {
		err := fmt.Errorf("bad response for listing backed up bases: %v", code)
		return &appError{Error: err, Message: string(data), Code: code}
	}

	rsp.Write(data)
	return nil
}

func listBaseBackupsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	url := fmt.Sprintf("%s/backups/%s?%s", option.Backup.DtableStorageServerUrl, uuid, r.URL.Query().Encode())
	code, data, err := utils.HttpCommon(http.MethodGet, url, nil, nil)
	if err != nil {
		err := fmt.Errorf("failed to list base backups: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if code != http.StatusOK {
		err := fmt.Errorf("bad response for listing backups: %v", code)
		return &appError{Error: err, Message: string(data), Code: code}
	}

	rsp.Write(data)
	return nil
}

type QueryRestoreTaskResponse struct {
	Status string `json:"status"`
}

func queryRestoreTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	taskID := r.URL.Query().Get("task_id")
	task, ok := worker.GetRestoreTask(uuid, taskID)
	if !ok {
		return &appError{
			Message: "task not found",
			Code:    http.StatusNotFound,
		}
	}

	data := encodeJSON(QueryRestoreTaskResponse{
		Status: task.Status,
	})
	w.Write(data)
	return nil
}

type RestoreBackupResponse struct {
	TaskID string `json:"task_id"`
}

func restoreBackupCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}

	v := mux.Vars(r)["version"]
	version, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		msg := fmt.Sprintf("invalid backup version %s: %v", v, err)
		return &appError{Message: msg, Code: http.StatusBadRequest}
	}
	if !r.URL.Query().Has("new-dtable-uuid") {
		msg := "new-dtable-uuid parameter is not specified"
		return &appError{Message: msg, Code: http.StatusBadRequest}
	}
	newDtableID := r.URL.Query().Get("new-dtable-uuid")

	if !partition.CheckBaseAssigned(newDtableID) {
		msg := fmt.Sprintf("base %s has not been assigned", newDtableID)
		return &appError{Message: msg, Code: http.StatusBadRequest}
	}

	base, err := bm.GetBase(newDtableID, false)
	if err == nil {
		base.Close(false)
	}
	if errors.Is(err, bm.ErrBaseNotExist) {
		// do nothing
	} else if err != nil {
		err := fmt.Errorf("failed to get base %s: %w", newDtableID, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else {
		msg := fmt.Sprintf("base %s already exists", newDtableID)
		return &appError{Message: msg, Code: http.StatusBadRequest}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	taskID, err := worker.AddRestoreTask(uuid, newDtableID, false, version)
	if errors.Is(err, worker.ErrTaskAlreadyRunning) {
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	} else if err != nil {
		err = fmt.Errorf("failed to add task: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	data := encodeJSON(RestoreBackupResponse{
		TaskID: taskID,
	})
	rsp.Write(data)
	return nil
}

func restoreBackup(dtableID string, restoreLatest bool, version uint64, newDtableID string) error {
	err := bm.Restore(dtableID, restoreLatest, version, newDtableID)
	if err != nil {
		return fmt.Errorf("failed to restore base %s: %w", dtableID, err)
	}

	base, err := bm.GetBase(newDtableID, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s: %w", newDtableID, err)
	}
	defer base.Close(true)
	tables, err := base.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get tables from base %s: %w", newDtableID, err)
	}
	for _, table := range tables {
		err = metabase.UpdateBaseStats(newDtableID, table.Name)
		if err != nil {
			return fmt.Errorf("failed to update base stats for table %s in base %s: %w", table.Name, newDtableID, err)
		}
	}

	return nil
}

func deleteBackupsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	code, data, err := removeBackups(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete backups: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if code != http.StatusOK {
		err := fmt.Errorf("bad response for delete backups: %v", code)
		return &appError{Error: err, Message: string(data), Code: code}
	}

	rsp.Write(data)
	return nil
}

func removeBackups(dtableID string) (int, []byte, error) {
	url := fmt.Sprintf("%s/backups/%s", option.Backup.DtableStorageServerUrl, dtableID)
	return utils.HttpCommon(http.MethodDelete, url, nil, nil)
}

type BackupAllResponse struct {
	Success bool `json:"success"`
}

func backupAllCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	rsp := BackupAllResponse{}
	err := bm.BackupAllBases()
	if err != nil {
		err = fmt.Errorf("failed to backup all bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp.Success = true
	w.Write(encodeJSON(rsp))
	return nil
}

type backupBaseResp struct {
	Success bool `json:"success"`
}

func backupBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	// check kvBase exists
	var kvBase *bm.Base
	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		if !errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
		return &appError{
			Message: bm.ErrBaseNotExist.Error(),
			Code:    http.StatusNotFound,
		}
	}
	defer kvBase.Close(false)

	err = bm.BackupBaseWithAsyncTask(uuid)
	if err != nil {
		// already in queue
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	}

	w.Write(encodeJSON(backupBaseResp{Success: true}))
	return nil
}

type backupBaseTaskRsp struct {
	Status string `json:"status"`
}

func queryBackupTaskCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !(user.IsDBAdmin || user.DtableUUID == uuid) {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	status, exists := bm.QueryBackupTask(uuid)
	if !exists {
		return &appError{
			Message: "task not found, it may be expired",
			Code:    http.StatusNotFound,
		}
	}
	result := backupBaseTaskRsp{
		Status: status,
	}
	bts, _ := json.Marshal(result)
	_, _ = w.Write(bts)
	return nil
}

type RestoreAllResponse struct {
	Success bool `json:"success"`
}

func restoreAllCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		return &appError{
			Error:   fmt.Errorf("dtable storage server is not specified in config"),
			Message: "dtable storage server is not specified in config",
			Code:    http.StatusServiceUnavailable,
		}
	}

	rsp := RestoreAllResponse{}
	err := restoreAllBases()
	if err != nil {
		if errors.Is(err, ErrBaseExists) {
			return &appError{Message: err.Error(), Code: http.StatusBadRequest}
		}
		err = fmt.Errorf("failed to restore all bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp.Success = true
	w.Write(encodeJSON(rsp))
	return nil
}

func restoreAllBases() error {
	bases, err := bm.ListBackedUpBases()
	if err != nil {
		return fmt.Errorf("failed to list backed up bases: %w", err)
	}

	for _, base := range bases {
		if base.ID == utils.MetabaseUUID {
			continue
		}
		if err := checkBaseExists(base.ID); err != nil {
			return err
		}
		if !partition.CheckBaseAssigned(base.ID) {
			continue
		}
		err = restoreBackup(base.ID, true, 0, base.ID)
		if err != nil {
			return fmt.Errorf("failed to restore backup of base %s: %w", base.ID, err)
		}
	}

	return nil
}

func checkBaseExists(baseID string) error {
	dir := filepath.Join(option.Storage.DataDir, baseID)
	_, err := os.Stat(dir)
	if !os.IsNotExist(err) {
		return ErrBaseExists
	}
	return nil
}
