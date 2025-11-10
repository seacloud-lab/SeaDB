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
	defer base.Close()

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
		}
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
	defer base.Close()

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

type UpdateColumnRequest struct {
	TableId    string         `json:"table_id"`
	ColumnKey  string         `json:"column_key"`
	ColumnName string         `json:"new_column_name"`
	ColumnData map[string]any `json:"update_column_data"`
}

type UpdateColumnResponse struct {
	Success bool `json:"success"`
}

func updateColumnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := UpdateColumnRequest{}
	res := UpdateColumnResponse{}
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
	defer base.Close()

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

	err = table.UpdateColumn(req.ColumnKey, req.ColumnName, req.ColumnData)
	if err != nil {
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
		}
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
	defer base.Close()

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
		if errors.Is(err, basemanager.ErrColumnNotExist) {
			return &appError{
				Error:   err,
				Message: "no such column",
				Code:    http.StatusBadRequest,
			}
		}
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
	TableId   string   `json:"table_id"`
	ColumnKey string   `json:"column_key"`
	OptionId  string   `json:"option_id"`
	OptionIds []string `json:"option_ids"`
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
	defer base.Close()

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

	optionIds := make(map[string]struct{})
	if req.OptionId != "" {
		optionIds[req.OptionId] = struct{}{}
	}
	for _, optionId := range req.OptionIds {
		if optionId != "" {
			optionIds[optionId] = struct{}{}
		}
	}

	if len(optionIds) == 0 {
		return &appError{
			Error:   err,
			Message: "no option id",
			Code:    http.StatusBadRequest,
		}
	}

	err = table.DeleteColumnOption(req.ColumnKey, optionIds)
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

type UpdateColumnOptionRequest struct {
	TableId    string         `json:"table_id"`
	ColumnKey  string         `json:"column_key"`
	OptionId   string         `json:"option_id"`
	OptionName string         `json:"new_option_name"`
	OptionData map[string]any `json:"update_option_data"`
}

type UpdateColumnOptionResponse struct {
	Success bool `json:"success"`
}

func updateColumnOptionCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	req := UpdateColumnOptionRequest{}
	res := UpdateColumnOptionResponse{}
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
	defer base.Close()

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

	err = table.UpdateColumnOption(req.ColumnKey, req.OptionId, req.OptionName, req.OptionData)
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
		}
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
