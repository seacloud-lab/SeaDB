package service

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"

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
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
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

	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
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

	columnKey, err := basemanager.CreateColumn(uuid, req.TableId, req.ColumnName, req.ColumnType, req.ColumnData)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.ColumnKey = columnKey
	rsp.Write(encodeJSON(res))

	requestStatus = RequestStatusSuccess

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
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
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

	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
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

	err = basemanager.DeleteColumn(uuid, req.TableId, req.ColumnKey)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Success = true
	rsp.Write(encodeJSON(res))

	requestStatus = RequestStatusSuccess

	return nil
}
