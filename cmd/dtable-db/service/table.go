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

type CreateTableRequest struct {
	TableName string `json:"table_name"`
}

type CreateTableResponse struct {
	TableId string `json:"table_id"`
}

func createTableCB(rsp http.ResponseWriter, r *http.Request) *appError {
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

	req := CreateTableRequest{}
	res := CreateTableResponse{}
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

	tableId, err := basemanager.CreateTable(uuid, req.TableName)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.TableId = tableId
	rsp.Write(encodeJSON(res))

	requestStatus = RequestStatusSuccess

	return nil
}

type DelTableRequest struct {
	TableId string `json:"table_id"`
}

type DelTableResponse struct {
	Success bool `json:"success"`
}

func deleteTableCB(rsp http.ResponseWriter, r *http.Request) *appError {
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

	req := DelTableRequest{}
	res := DelTableResponse{}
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

	err = basemanager.DeleteTable(uuid, req.TableId)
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
