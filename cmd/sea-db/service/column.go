package service

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
)

type CreateColumnRequest struct {
	TableId    string         `json:"table_id"`
	TableName  string         `json:"table_name"`
	ColumnName string         `json:"column_name"`
	ColumnType string         `json:"column_type"`
	ColumnData map[string]any `json:"column_data"`
}

type CreateColumnResponse struct {
	ColumnKey string `json:"column_key"`
}

func createColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := CreateColumnRequest{}
	res := CreateColumnResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	if req.ColumnType == "formula" {
		column := sqltypes.Column{Name: req.ColumnName, Type: req.ColumnType, Data: req.ColumnData}
		if err := optimizer.ValidateFormulaColumn(table, &column); err != nil {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
	}

	columnKey, err := table.CreateColumn(req.ColumnName, req.ColumnType, req.ColumnData)
	if err != nil {
		if errors.Is(err, basemanager.ErrColumnInTemplate) {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		if errors.Is(err, basemanager.ErrColumnTypeNotSupported) {
			return &appError{
				Error:   err,
				Message: "column type not supported",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrColumnExist) {
			return &appError{
				Error:   err,
				Message: "column already exists",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.ColumnKey = columnKey
	rsp.Write(encodeJSON(res))

	return nil
}

type DelColumnRequest struct {
	TableId    string `json:"table_id"`
	TableName  string `json:"table_name"`
	ColumnKey  string `json:"column_key"`
	ColumnName string `json:"column_name"`
}

type DelColumnResponse struct {
	Success bool `json:"success"`
}

func deleteColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := DelColumnRequest{}
	res := DelColumnResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}
	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	err = table.DeleteColumn(req.ColumnKey, req.ColumnName)
	if err != nil {
		if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type UpdateColumnRequest struct {
	TableId       string         `json:"table_id"`
	TableName     string         `json:"table_name"`
	ColumnKey     string         `json:"column_key"`
	ColumnName    string         `json:"column_name"`
	NewColumnName string         `json:"new_column_name"`
	ColumnData    map[string]any `json:"update_column_data"`
}

type UpdateColumnResponse struct {
	Success bool `json:"success"`
}

func updateColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := UpdateColumnRequest{}
	res := UpdateColumnResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	column := table.ColumnsByKey[req.ColumnKey]
	if req.ColumnKey == "" {
		column = table.ColumnsByName[req.ColumnName]
	}
	if column != nil && column.Type == "formula" {
		copyColumn := column.Copy()
		data, _ := copyColumn.Data.(map[string]any)
		if data == nil {
			data = make(map[string]any)
		}
		for key, value := range req.ColumnData {
			data[key] = value
		}
		copyColumn.Data = data
		if req.NewColumnName != "" {
			copyColumn.Name = req.NewColumnName
		}
		if err := optimizer.ValidateFormulaColumn(table, copyColumn); err != nil {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
	}

	err = table.UpdateColumn(req.ColumnKey, req.ColumnName, req.NewColumnName, req.ColumnData)
	if err != nil {
		if errors.Is(err, basemanager.ErrColumnTypeNotSupported) {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		if errors.Is(err, basemanager.ErrColumnExist) {
			return &appError{
				Error:   err,
				Message: "column name already exists",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrColumnNotExist) {
			return &appError{
				Error:   err,
				Message: "no such column",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type CreateColumnOptionRequest struct {
	TableId    string         `json:"table_id"`
	TableName  string         `json:"table_name"`
	ColumnKey  string         `json:"column_key"`
	ColumnName string         `json:"column_name"`
	OptionName string         `json:"option_name"`
	OptionData map[string]any `json:"option_data"`
}

type CreateColumnOptionResponse struct {
	OptionId string `json:"option_id"`
}

func createColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := CreateColumnOptionRequest{}
	res := CreateColumnOptionResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	optionId, err := table.CreateColumnOption(req.ColumnKey, req.ColumnName, req.OptionName, req.OptionData)
	if err != nil {
		if errors.Is(err, basemanager.ErrColumnNotExist) {
			return &appError{
				Error:   err,
				Message: "no such column",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.OptionId = optionId
	rsp.Write(encodeJSON(res))

	return nil
}

type DelColumnOptionRequest struct {
	TableId     string   `json:"table_id"`
	TableName   string   `json:"table_name"`
	ColumnKey   string   `json:"column_key"`
	ColumnName  string   `json:"column_name"`
	OptionId    string   `json:"option_id"`
	OptionName  string   `json:"option_name"`
	OptionIds   []string `json:"option_ids"`
	OptionNames []string `json:"option_names"`
}

type DelColumnOptionResponse struct {
	Success bool   `json:"success"`
	TaskID  string `json:"task_id"`
}

type DeleteColumnOptionTaskResponse struct {
	Status string `json:"status"`
}

func queryDeleteColumnOptionTaskCB(rsp http.ResponseWriter, r *http.Request) *appError {
	taskID := r.URL.Query().Get("task_id")
	uuid := mux.Vars(r)["dtable-uuid"]

	task := worker.GetDeleteColumnOptionTask(uuid, taskID)
	if task == nil {
		return &appError{
			Code:    http.StatusNotFound,
			Message: "task not found",
		}
	}

	res := DeleteColumnOptionTaskResponse{
		Status: string(task.Status),
	}
	rsp.Write(encodeJSON(res))
	return nil
}

func deleteColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := DelColumnOptionRequest{}
	res := DelColumnOptionResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	optionIds := make(map[string]struct{})
	optionNames := make(map[string]struct{})
	if req.OptionId != "" {
		optionIds[req.OptionId] = struct{}{}
	}
	for _, optionId := range req.OptionIds {
		if optionId != "" {
			optionIds[optionId] = struct{}{}
		}
	}
	if req.OptionName != "" {
		optionNames[req.OptionName] = struct{}{}
	}
	for _, optionName := range req.OptionNames {
		if optionName != "" {
			optionNames[optionName] = struct{}{}
		}
	}

	if len(optionIds) == 0 && len(optionNames) == 0 {
		return &appError{
			Error:   err,
			Message: "no option id and option name",
			Code:    http.StatusBadRequest,
		}
	}

	columnKey, targetOptionIDs, err := table.PrepareDeleteColumnOption(req.ColumnKey, req.ColumnName, optionIds, optionNames)
	if err != nil {
		if errors.Is(err, basemanager.ErrOptionMissingID) {
			return &appError{
				Error:   err,
				Message: "option has no id and cannot be deleted asynchronously",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrColumnTypeNotSupported) {
			return &appError{
				Error:   err,
				Message: "column is neither single-select nor multiple-select",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Error:   err,
				Message: "table not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	task := worker.NewDeleteColumnOptionTask(base.ID, table.Id, columnKey, targetOptionIDs)
	err = worker.EnqueueDeleteColumnOptionTask(task)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Success = true
	res.TaskID = task.ID
	rsp.Write(encodeJSON(res))

	return nil
}

type UpdateColumnOptionRequest struct {
	TableId       string         `json:"table_id"`
	TableName     string         `json:"table_name"`
	ColumnKey     string         `json:"column_key"`
	ColumnName    string         `json:"column_name"`
	OptionId      string         `json:"option_id"`
	OptionName    string         `json:"option_name"`
	NewOptionName string         `json:"new_option_name"`
	OptionData    map[string]any `json:"update_option_data"`
}

type UpdateColumnOptionResponse struct {
	Success bool `json:"success"`
}

func updateColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := UpdateColumnOptionRequest{}
	res := UpdateColumnOptionResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	err = table.UpdateColumnOption(req.ColumnKey, req.ColumnName, req.OptionId, req.OptionName, req.NewOptionName, req.OptionData)
	if err != nil {
		if errors.Is(err, basemanager.ErrColumnNotExist) {
			return &appError{
				Error:   err,
				Message: "no such column",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrOptionNotExist) {
			return &appError{
				Error:   err,
				Message: "no such option",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrOptionExist) {
			return &appError{
				Error:   err,
				Message: "option name already exists",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type CopyColumnRequest struct {
	TableId       string `json:"table_id"`
	TableName     string `json:"table_name"`
	SrcColumnName string `json:"src_column_name"`
	DstColumnName string `json:"dst_column_name"`
}

type CopyColumnResponse struct {
	ColumnKey string `json:"column_key"`
}

func copyColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := CopyColumnRequest{}
	res := CopyColumnResponse{}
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

	base, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, false)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	columnKey, err := table.CopyColumn(req.SrcColumnName, req.DstColumnName)
	if err != nil {
		if errors.Is(err, basemanager.ErrColumnTypeNotSupported) {
			return &appError{
				Error:   err,
				Message: "column type not supported",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrColumnExist) {
			return &appError{
				Error:   err,
				Message: "destination column already exists",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrColumnNotExist) {
			return &appError{
				Error:   err,
				Message: "no such source column",
				Code:    http.StatusBadRequest,
			}
		} else if errors.Is(err, basemanager.ErrMetadataManagedByTemplate) {
			return &appError{
				Error:   err,
				Message: "base metadata is managed by template",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.ColumnKey = columnKey
	rsp.Write(encodeJSON(res))

	return nil
}
