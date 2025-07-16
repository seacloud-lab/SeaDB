package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/sqltxn"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/dgraph-io/badger/v3"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

type beginTxnResponse struct {
	TxnId string `json:"txn_id"`
}

func beginTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed
	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}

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

	// we don't close kvBase until the transaction discard.
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrNeedRedirectLeader) {
			return redirectRequest(rsp, r)
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	id, err := sqltxn.BeginTxn(kvBase)
	if err != nil {
		return &appError{
			Message: "internal server error",
			Error:   fmt.Errorf("failed to begin transaction for base %s, err: %w", uuid, err),
			Code:    http.StatusInternalServerError,
		}
	}
	data, _ := json.Marshal(beginTxnResponse{TxnId: id})
	_, _ = rsp.Write(data)
	return nil
}

func execTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}
	start, requestStatus := time.Now(), RequestStatusFailed
	jwtToken := utils.GetAuthorizationToken(r.Header)
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	wrpTx, err := sqltxn.GetTxn(txnId)
	if err != nil {
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	}
	kvBase := wrpTx.GetBase()
	uuid := kvBase.ID
	user, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}
	info := "SQL:"
	defer func() { logAccessInfo(start, r, user, uuid, info, requestStatus) }()

	req := QueryRequest{ConvertKeys: true}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return &appError{
			Error:   err,
			Message: "invalid http body: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	if req.Sql == "" {
		return &appError{
			Message: "invalid http body: missing sql payload",
			Code:    http.StatusBadRequest,
		}
	} else if len(req.Sql) > maxSqlSize {
		return &appError{
			Message: "sql exceed the limit 1MB",
			Code:    http.StatusBadRequest,
		}
	}
	info += "[" + req.Sql + "]"

	node, err := parser.Parse(req.Sql)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	req.Node = node

	tx := wrpTx.GetTxn()
	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase
	meta, data, redirect, err := RunQuery(r.Context(), bases, jwtToken, user.UserName, &req, false, tx)
	if err != nil {
		switch {
		case
			errors.Is(err, ErrInsertPermissionDenied),
			errors.Is(err, ErrUpdatePermissionDenied),
			errors.Is(err, ErrDeletePermissionDenied),
			errors.Is(err, ErrInsertBaseNotExist),
			errors.Is(err, optimizer.ErrCheckFailure):

			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, optimizer.ErrExecCostExceeded):

			var e *optimizer.PlanError
			if errors.As(err, &e) {
				log.Infof("failed to run query %q in base %s by user %s: %v\n%s", req.Sql, uuid, user.UserName, err, e.Explain)
			}
			return &appError{
				Message: "execution cost exceeded",
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, badger.ErrConflict):
			return &appError{
				Message: "please retry",
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.Canceled):
			requestStatus = RequestStatusCanceled
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		default:
			return &appError{
				Error:   fmt.Errorf("failed to exec transaction base: %s, err: %w", uuid, err),
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}
	}
	if redirect {
		return redirectRequest(rsp, r)
	}
	writeResponse(rsp, true, meta, data)
	requestStatus = RequestStatusSuccess
	return nil
}

func commitTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	wrpTx, err := sqltxn.GetTxn(txnId)
	if err != nil {
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	}
	uuid := wrpTx.GetBase().ID

	updateTables, err := sqltxn.Commit(txnId)
	if err != nil {
		if errors.Is(err, sqltxn.ErrTxnNotFound) {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		if errors.Is(err, badger.ErrConflict) {
			return &appError{
				Error:   err,
				Message: "please retry",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to commit transaction base: %s, err: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	// update metaData
	for table := range updateTables {
		_ = metabase.UpdateBaseStats(uuid, table)
	}
	return nil
}

func rollBackTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	if !replica.AmLeader() {
		return redirectRequest(rsp, r)
	}

	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	sqltxn.Rollback(txnId)
	return nil
}
