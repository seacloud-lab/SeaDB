package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
)

type InsertRowsRequest struct {
	TableId   string         `json:"table_id"`
	TableName string         `json:"table_name"`
	Rows      []sqltypes.Row `json:"rows"`
	Replace   bool           `json:"replace"`
}

type InsertRowsResponse struct {
	PrimaryKeys  []uint64 `json:"pks"`
	RowCount     int      `json:"inserted_row_count"`
	ErrorMessage string   `json:"error_message"`
}

func insertRowsCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	applyDefault := strings.ToUpper(r.URL.Query().Get("apply_default")) == "TRUE"
	req := InsertRowsRequest{}
	rsp := InsertRowsResponse{}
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

	pks, count, appErr := insertRows(r.Context(), user.UserName, uuid, req.TableId, req.TableName, jwtToken, req.Rows, applyDefault, req.Replace)
	if appErr != nil {
		rsp.PrimaryKeys = pks
		rsp.RowCount = count
		rsp.ErrorMessage = appErr.Message
		appErr.Message = string(encodeJSON(rsp))
		return appErr
	}

	rsp.PrimaryKeys = pks
	rsp.RowCount = count
	w.Write(encodeJSON(rsp))
	return nil
}

func insertRows(ctx context.Context, uid, uuid, tableId, tableName, jwtToken string, rows []sqltypes.Row, applyDefault, replace bool) ([]uint64, int, *appError) {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return nil, 0, &appError{
				Error:   err,
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}
		}
		return nil, 0, &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close()

	tableId, appErr := getTableId(kvBase, tableId, tableName)
	if appErr != nil {
		return nil, 0, appErr
	}
	dmlLog := kvBase.GetDMLLog(tableId)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	kvTable, appErr := getTableByIdOrName(kvBase, tableId, tableName, true)
	if appErr != nil {
		return nil, 0, appErr
	}

	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanWriteTableData(kvTable.Name) {
		return nil, 0, &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	rows, err = checkInsertingRows(kvTable, rows, applyDefault)
	if err != nil {
		return nil, 0, &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	ctx, task := prepareAutomationTask(ctx, kvTable, nil, insertOperation(replace))
	if !replace {
		pks, err := kvTable.Insert(ctx, rows, nil)
		if err != nil {
			if kv.IsTxConflict(err) {
				return pks, len(pks), &appError{
					Error:   fmt.Errorf("failed to insert rows to base %s: %w", uuid, err),
					Message: "conflict with another transaction",
					Code:    http.StatusConflict,
				}
			}
			return pks, len(pks), &appError{
				Error:   fmt.Errorf("failed to insert rows to base %s: %w", uuid, err),
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		enqueueAutomationTask(task)
		return pks, len(rows), nil
	} else {
		pks, err := kvTable.Replace(ctx, rows, nil)
		if err != nil {
			if kv.IsTxConflict(err) {
				return pks, len(pks), &appError{
					Error:   fmt.Errorf("failed to replace rows to base %s: %w", uuid, err),
					Message: "conflict with another transaction",
					Code:    http.StatusConflict,
				}
			}
			return pks, len(pks), &appError{
				Error:   fmt.Errorf("failed to replace rows to base %s: %w", uuid, err),
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		enqueueAutomationTask(task)
		return pks, len(rows), nil
	}
}

func getTableId(base *basemanager.Base, tableId, tableName string) (string, *appError) {
	if tableId == "" && tableName == "" {
		return "", &appError{
			Message: "require table_id or table_name",
			Code:    http.StatusBadRequest,
		}
	}

	if tableId != "" {
		return tableId, nil
	}

	table, err := base.GetTableByName(tableName, false, nil)
	if err == nil {
		return table.Id, nil
	}
	if !errors.Is(err, basemanager.ErrTableNotExist) {
		return "", &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return "", &appError{
		Message: fmt.Sprintf("table name [%s] or id [%s] not exists in KV base %s", tableName, tableId, base.ID),
		Code:    http.StatusNotFound,
	}
}

func checkInsertingRows(table *basemanager.Table, rows []sqltypes.Row, applyDefault bool) ([]sqltypes.Row, error) {
	var newRows []sqltypes.Row
	defaultMap := make(map[string]interface{})
	if applyDefault {
		for _, col := range table.Columns {
			if data, ok := col.Data.(map[string]interface{}); ok {
				if data["enable_fill_default_value"] == true {
					defaultMap[col.Name] = data["default_value"]
				}
			}
		}
	}

	for i, row := range rows {
		newRow := make(sqltypes.Row)

		if applyDefault && len(defaultMap) > 0 {
			for key, v := range defaultMap {
				if !row.Exist(key) {
					row.Set(key, v)
				}
			}
		}

		for key, val := range row {
			// check columns
			col, ok := table.ColumnsByName[key]
			if !ok {
				continue
			}
			if !col.CanInsert(true) {
				err := fmt.Errorf("row[%d]: not allowed to update column %s", i, key)
				return nil, err
			}
			val, err := convertValue(col, val, true)
			if err != nil {
				err := fmt.Errorf("row[%d]: %s", i, err)
				return nil, err
			}
			newRow[col.Key] = val
		}

		newRows = append(newRows, newRow)
	}
	return newRows, nil
}

func convertValue(col *sqltypes.Column, val interface{}, convertOptions bool) (interface{}, error) {
	v, err := basemanager.ConvertValue(col, val, convertOptions)
	if err != nil {
		return nil, fmt.Errorf("column %s has %s", col.Key, err)
	}

	if v == nil {
		return nil, nil
	}
	return v, nil
}

type UpdateRowsRequest struct {
	TableId   string       `json:"table_id"`
	TableName string       `json:"table_name"`
	Updates   []UpdatedRow `json:"updates"`
}

type UpdatedRow struct {
	PrimaryKey uint64       `json:"pk"`
	Row        sqltypes.Row `json:"row"`
}

type UpdateRowsResponse struct {
	Success bool `json:"success"`
}

func updateRowsCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	req := UpdateRowsRequest{}
	rsp := UpdateRowsResponse{}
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

	if len(req.Updates) > 1000 {
		return &appError{
			Message: "Exceed the operation limit on rows",
			Code:    http.StatusRequestEntityTooLarge,
		}
	}

	appErr := updateRows(r.Context(), uuid, req.TableId, req.TableName, req.Updates)
	if appErr != nil {
		return appErr
	}

	rsp.Success = true
	w.Write(encodeJSON(rsp))

	return nil
}

func updateRows(ctx context.Context, uuid, tableId, tableName string, updatedRows []UpdatedRow) *appError {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close()

	tableId, appErr := getTableId(kvBase, tableId, tableName)
	if appErr != nil {
		return appErr
	}
	dmlLog := kvBase.GetDMLLog(tableId)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	bmTable, appErr := getTableByIdOrName(kvBase, tableId, tableName, true)
	if appErr != nil {
		return appErr
	}

	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanWriteTableData(bmTable.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	bmUpdatedRows, err := checkBMUpdatedRows(bmTable, updatedRows)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}

	pks := make([]uint64, len(updatedRows))
	for i := range updatedRows {
		pks[i] = updatedRows[i].PrimaryKey
	}
	blocker, err := bmTable.CC.ModifyRows(ctx, pks)
	if err != nil {
		return &appError{
			Error:   fmt.Errorf("failed to update rows in base %s from basemanager: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer blocker.Close()

	ctx, task := prepareAutomationTask(ctx, bmTable, nil, "update")
	err = bmTable.Update(ctx, bmUpdatedRows, nil)
	if err != nil {
		if kv.IsTxConflict(err) {
			return &appError{
				Error:   fmt.Errorf("failed to update rows in base %s from basemanager: %w", uuid, err),
				Message: "conflict with another transaction",
				Code:    http.StatusConflict,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to update rows in base %s from basemanager: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	enqueueAutomationTask(task)
	return nil
}

func checkBMUpdatedRows(bmTable *basemanager.Table, updatedRows []UpdatedRow) ([]basemanager.UpdatedRow, error) {
	var (
		bmRowPKs []uint64
		bmRows   []sqltypes.Row
	)
	for _, row := range updatedRows {
		bmRowPKs = append(bmRowPKs, row.PrimaryKey)
		bmRows = append(bmRows, row.Row)
	}

	var err error
	bmRows, err = checkUpdateRows(bmTable, bmRows)
	if err != nil {
		return nil, err
	}

	bmUpdatedRows := make([]basemanager.UpdatedRow, len(bmRowPKs))
	for i := range bmRowPKs {
		bmUpdatedRows[i].PKey = bmRowPKs[i]
		bmUpdatedRows[i].UpdatedValues = bmRows[i]
	}

	return bmUpdatedRows, nil
}

func checkUpdateRows(table *basemanager.Table, rows []sqltypes.Row) ([]sqltypes.Row, error) {
	var newRows []sqltypes.Row
	for i, row := range rows {
		newRow := make(sqltypes.Row)

		for key, val := range row {
			// check columns
			col, ok := table.ColumnsByName[key]
			if !ok {
				continue
			}

			if !col.CanUpdate() {
				err := fmt.Errorf("row[%d]: not allowed to update column %s", i, key)
				return nil, err
			}

			val, err := convertValue(col, val, true)
			if err != nil {
				err := fmt.Errorf("row[%d]: %s", i, err)
				return nil, err
			}
			newRow[col.Key] = val
		}

		newRows = append(newRows, newRow)
	}
	return newRows, nil
}

type DeleteRowsRequest struct {
	TableId   string   `json:"table_id"`
	TableName string   `json:"table_name"`
	RowPKs    []uint64 `json:"pks"`
}

type DeleteRowsResponse struct {
	DeletedRows int `json:"deleted_rows"`
}

func deleteRowsCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)

	req := DeleteRowsRequest{}
	rsp := DeleteRowsResponse{}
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

	if len(req.RowPKs) > 10000 {
		return &appError{
			Message: "Exceed the operation limit on rows",
			Code:    http.StatusRequestEntityTooLarge,
		}
	}
	count, appErr := deleteRows(r.Context(), jwtToken, uuid, req.TableId, req.TableName, req.RowPKs)
	if appErr != nil {
		return appErr
	}

	rsp.DeletedRows = count
	w.Write(encodeJSON(rsp))
	return nil
}

func deleteRows(ctx context.Context, token, uuid, tableId, tableName string, rowPKs []uint64) (int, *appError) {
	bmBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return 0, &appError{
				Error:   err,
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}
		}
		return 0, &appError{
			Error:   fmt.Errorf("failed to get base %s from basemamager: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer bmBase.Close()

	tableId, appErr := getTableId(bmBase, tableId, tableName)
	if appErr != nil {
		return 0, appErr
	}
	dmlLog := bmBase.GetDMLLog(tableId)
	dmlLog.RLock()
	defer dmlLog.RUnlock()

	bmTable, appErr := getTableByIdOrName(bmBase, tableId, tableName, true)
	if appErr != nil {
		return 0, appErr
	}

	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanWriteTableData(bmTable.Name) {
		return 0, &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	err = bmTable.Delete(ctx, rowPKs, nil)
	if err != nil {
		if kv.IsTxConflict(err) {
			return 0, &appError{
				Error:   fmt.Errorf("failed to delete rows in base %s: %w", uuid, err),
				Message: "conflict with another transaction",
				Code:    http.StatusConflict,
			}
		}
		return 0, &appError{
			Error:   fmt.Errorf("failed to delete rows in base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return len(rowPKs), nil
}
