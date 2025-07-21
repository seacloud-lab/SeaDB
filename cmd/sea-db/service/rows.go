package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
)

type InsertRowsRequest struct {
	TableId   string         `json:"table_id"`
	TableName string         `json:"table_name"`
	Rows      []sqltypes.Row `json:"rows"`
}

type InsertRowsResponse struct {
	RowCount int `json:"inserted_row_count"`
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
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	count, appErr := insertRows(r.Context(), user.UserName, uuid, req.TableId, req.TableName, jwtToken, req.Rows, applyDefault)
	if appErr != nil {
		return appErr
	}

	rsp.RowCount = count
	w.Write(encodeJSON(rsp))
	return nil
}

func insertRows(ctx context.Context, uid, uuid, tableId, tableName, jwtToken string, rows []sqltypes.Row, applyDefault bool) (int, *appError) {
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return 0, &appError{
				Error:   err,
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}
		}
		return 0, &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close(false)
	kvTable, appErr := getTableByIdOrName(kvBase, tableId, tableName)
	if appErr != nil {
		return 0, appErr
	}
	rows, err = checkInsertingRows(kvTable, rows, applyDefault)
	if err != nil {
		return 0, &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	err = kvTable.Insert(ctx, rows, uid, nil)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to insert rows to base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	err = metabase.UpdateBaseStats(uuid, tableName)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to update base stats for table %s in base %s: %w", tableName, uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return len(rows), nil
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

	valid := false
	switch col.Kind {
	case sqltypes.KindFloat, sqltypes.KindDuration:
		if _, ok := v.(float64); ok {
			valid = true
		}
	case sqltypes.KindString:
		if _, ok := v.(string); ok {
			valid = true
		}
	case sqltypes.KindTime:
		if _, ok := v.(time.Time); ok {
			valid = true
		}
	case sqltypes.KindSlice:
		if _, ok := v.([]interface{}); ok {
			valid = true
		} else if _, ok = v.([]string); ok {
			valid = true
		}
	case sqltypes.KindBool:
		if _, ok := v.(bool); ok {
			valid = true
		}
	case sqltypes.KindOther:
		if _, ok := v.(map[string]interface{}); ok {
			valid = true
		}
	}

	if !valid {
		return nil, fmt.Errorf("column %s has invalid value", col.Key)
	}
	return v, nil
}

type UpdateRowsRequest struct {
	TableId   string       `json:"table_id"`
	TableName string       `json:"table_name"`
	Updates   []UpdatedRow `json:"updates"`
}

type UpdatedRow struct {
	PrimaryKey uint64       `json:"primary_key"`
	Row        sqltypes.Row `json:"row"`
}

type UpdateRowsResponse struct {
	Success bool `json:"success"`
}

func updateRowsCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	req := UpdateRowsRequest{}
	rsp := UpdateRowsResponse{}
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
	if len(req.Updates) > 1000 {
		return &appError{
			Message: "Exceed the operation limit on rows",
			Code:    http.StatusRequestEntityTooLarge,
		}
	}
	appErr := updateRows(r.Context(), jwtToken, user.UserName, uuid, req.TableId, req.TableName, req.Updates)
	if appErr != nil {
		return appErr
	}

	rsp.Success = true
	w.Write(encodeJSON(rsp))

	return nil
}

func updateRows(ctx context.Context, token, uid, uuid, tableId, tableName string, updatedRows []UpdatedRow) *appError {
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
	defer kvBase.Close(false)

	bmTable, appErr := getTableByIdOrName(kvBase, tableId, tableName)
	if appErr != nil {
		return appErr
	}

	bmUpdatedRows, err := checkBMUpdatedRows(bmTable, updatedRows)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}

	err = bmTable.Update(ctx, bmUpdatedRows, uid, nil)
	if err != nil {
		return &appError{
			Error:   fmt.Errorf("failed to update rows in base %s from basemanager: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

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
		bmUpdatedRows[i].Data = bmRows[i]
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
	RowPKs    []uint64 `json:"primary_keys"`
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
	err = json.Unmarshal(body, &req)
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
	defer bmBase.Close(false)

	bmTable, appErr := getTableByIdOrName(bmBase, tableId, tableName)
	if appErr != nil {
		return 0, appErr
	}

	err = bmTable.Delete(ctx, rowPKs, true, nil, true)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to delete rows in base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	err = metabase.UpdateBaseStats(uuid, bmTable.Name)
	if err != nil {
		return len(rowPKs), &appError{
			Error:   fmt.Errorf("failed to update base stats for table %s in base %s: %w", bmTable.Name, uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return len(rowPKs), nil
}
