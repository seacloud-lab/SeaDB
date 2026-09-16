package service

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

type CreateTableRequest struct {
	TableName         string `json:"table_name"`
	TemplateBaseName  string `json:"template_base_name"`
	TemplateTableName string `json:"template_table_name"`
}

type CreateTableResponse struct {
	TableId string `json:"table_id"`
}

func createTableCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := CreateTableRequest{}
	res := CreateTableResponse{}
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

	if req.TableName == "" {
		return &appError{Message: "empty table name", Code: http.StatusBadRequest}
	}

	if req.TemplateBaseName == "" && req.TemplateTableName != "" {
		tplInfo, err := metabase.GetDefaultTemplateByUser(req.Context().user.UserName)
		if err != nil {
			err = fmt.Errorf("failed to get default template: %w", err)
			return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
		}
		req.TemplateBaseName = tplInfo.Name
	}

	if req.TemplateBaseName != "" && req.TemplateTableName == "" {
		return &appError{Message: "empty template table name", Code: http.StatusBadRequest}
	}

	if strings.Contains(req.TableName, "*") {
		return &appError{Message: "table names must not contain *", Code: http.StatusBadRequest}
	}

	if !user.CanManageTableSchema(req.TableName) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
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

	var tableId string
	if req.TemplateBaseName != "" && req.TemplateTableName != "" {
		info, err := metabase.GetTemplateByName(r.Context(), req.TemplateBaseName)
		if err != nil {
			if errors.Is(err, metabase.ErrTemplateNotFound) {
				return &appError{Message: "template not found", Code: http.StatusBadRequest}
			}
			return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
		}

		tplBaseID := info.ID

		tableId, err = base.CreateTableFromTemplate(r.Context(), req.TableName, tplBaseID, req.TemplateTableName)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableExist) {
				return &appError{
					Error:   err,
					Message: "table already exists",
					Code:    http.StatusBadRequest,
				}
			}
			if errors.Is(err, basemanager.ErrTemplateTableNotAvailable) {
				return &appError{Error: err, Message: "template table not found", Code: http.StatusBadRequest}
			}
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		table, err := base.GetTableByID(tableId, true, nil)
		if err != nil {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		if err := metabase.BindTableToTemplate(r.Context(), uuid, tableId, tplBaseID, table.TemplateTableID); err != nil {
			if err := base.DeleteTable(tableId, req.TableName); err != nil {
				log.Errorf("failed to rollback table %s after bind failure: %v", tableId, err)
			}
			err := fmt.Errorf("failed to bind table %s to template %s in metabase: %w", tableId, tplBaseID, err)
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	} else {
		tableId, err = base.CreateTable(req.TableName)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableExist) {
				return &appError{
					Error:   err,
					Message: "table already exists",
					Code:    http.StatusBadRequest,
				}
			}
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.TableId = tableId
	rsp.Write(encodeJSON(res))

	return nil
}

type DelTableRequest struct {
	TableId   string `json:"table_id"`
	TableName string `json:"table_name"`
}

type DelTableResponse struct {
	Success bool `json:"success"`
}

func deleteTableCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := DelTableRequest{}
	res := DelTableResponse{}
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

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, true)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	tableID := table.Id
	isBound := table.IsBoundTable()

	err = base.DeleteTable(req.TableId, req.TableName)
	if err != nil {
		if errors.Is(err, basemanager.ErrTemplateBaseTableCannotBeDeleted) {
			return &appError{
				Error:   err,
				Message: "tables in template base cannot be deleted",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if isBound {
		if err := metabase.RemoveTableTemplateBinding(r.Context(), uuid, tableID); err != nil {
			log.Errorf("failed to remove table template binding for base %s table %s: %v", uuid, tableID, err)
		}
	}

	syncTemplateVersionAndScheduleUpgrade(r.Context(), base)

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type UpdateTableRequest struct {
	TableId      string `json:"table_id"`
	TableName    string `json:"table_name"`
	NewTableName string `json:"new_table_name"`
}

type UpdateTableResponse struct {
	Success bool `json:"success"`
}

func updateTableCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := UpdateTableRequest{}
	res := UpdateTableResponse{}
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

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, true)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) || !user.CanManageTableSchema(req.NewTableName) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	err = base.UpdateTable(req.TableId, req.TableName, req.NewTableName)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableExist) {
			return &appError{
				Error:   err,
				Message: "table name already exists",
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

type UpdateRowCountRequest struct {
	TableId   string `json:"table_id"`
	TableName string `json:"table_name"`
}

type UpdateRowCountResponse struct {
	Success bool `json:"success"`
}

func updateRowCountCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := UpdateRowCountRequest{}
	res := UpdateRowCountResponse{}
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

	table, appErr := getTableByIdOrName(base, req.TableId, req.TableName, true)
	if appErr != nil {
		return appErr
	}

	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	basemanager.RecalculateRowCountChannel <- &basemanager.UpdateRowCountTask{BaseId: uuid, TableId: table.Id}

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}
