package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
)

type CreateColumnRequest struct {
	TableId    string         `json:"table_id"`
	ColumnName string         `json:"column_name"`
	ColumnType string         `json:"column_type"`
	ColumnData map[string]any `json:"column_data"`
}

type CreateColumnResponse struct {
	ColumnKey string `json:"column_key"`
}

func createColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := CreateColumnRequest{}
	res := CreateColumnResponse{}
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
	defer base.Close(false)

	table, err := base.GetTableByID(req.TableId, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Error:   err,
				Message: "table not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get table %s: %w", req.TableId, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	columnKey, err := table.CreateColumn(req.ColumnName, req.ColumnType, req.ColumnData)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.ColumnKey = columnKey
	rsp.Write(encodeJSON(res))

	return nil
}

type DelColumnRequest struct {
	TableId   string `json:"table_id"`
	ColumnKey string `json:"column_key"`
}

type DelColumnResponse struct {
	Success bool `json:"success"`
}

func deleteColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := DelColumnRequest{}
	res := DelColumnResponse{}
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
	defer base.Close(false)

	table, err := base.GetTableByID(req.TableId, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Error:   err,
				Message: "table not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get table %s: %w", req.TableId, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	err = table.DeleteColumn(req.ColumnKey)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type CreateColumnOptionRequest struct {
	TableId    string         `json:"table_id"`
	ColumnKey  string         `json:"column_key"`
	OptionName string         `json:"option_name"`
	OptionData map[string]any `json:"option_data"`
}

type CreateColumnOptionResponse struct {
	OptionId string `json:"option_id"`
}

func createColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := CreateColumnOptionRequest{}
	res := CreateColumnOptionResponse{}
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
	defer base.Close(false)

	table, err := base.GetTableByID(req.TableId, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Error:   err,
				Message: "table not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get table %s: %w", req.TableId, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	optionId, err := table.CreateColumnOption(req.ColumnKey, req.OptionName, req.OptionData)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.OptionId = optionId
	rsp.Write(encodeJSON(res))

	return nil
}

type DelColumnOptionRequest struct {
	TableId   string `json:"table_id"`
	ColumnKey string `json:"column_key"`
	OptionId  string `json:"option_id"`
}

type DelColumnOptionResponse struct {
	Success bool `json:"success"`
}

func deleteColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := DelColumnOptionRequest{}
	res := DelColumnOptionResponse{}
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
	defer base.Close(false)

	table, err := base.GetTableByID(req.TableId, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return &appError{
				Error:   err,
				Message: "table not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to get table %s: %w", req.TableId, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	err = table.DeleteColumnOption(req.ColumnKey, req.OptionId)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}
