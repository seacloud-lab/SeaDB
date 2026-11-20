package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/storage/sqltxn"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

type beginTxnResponse struct {
	TxnId string `json:"txn_id"`
}

func beginTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	info, start, requestStatus := "SQL:", time.Now(), RequestStatusFailed

	uuid := mux.Vars(r)["dtable-uuid"]
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	defer func() { logAccessInfo(start, r, user, uuid, info, requestStatus) }()

	// we don't close kvBase until the transaction discard.
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	id, err := sqltxn.BeginTxn(kvBase, user.UserName)
	if err != nil {
		kvBase.Close()
		if errors.Is(err, sqltxn.ErrTxnNotSupported) {
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Message: "internal server error",
			Error:   fmt.Errorf("failed to begin transaction for base %s, err: %w", uuid, err),
			Code:    http.StatusInternalServerError,
		}
	}
	data, _ := sonic.Marshal(beginTxnResponse{TxnId: id})
	_, _ = rsp.Write(data)
	return nil
}

// txnAppError maps transaction state and storage errors, returning fallback for other errors.
func txnAppError(err error, fallback *appError) *appError {
	switch {
	case errors.Is(err, sqltxn.ErrTxnNotFound):
		return &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}
	case errors.Is(err, sqltxn.ErrTxnPermissionDenied):
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	case errors.Is(err, sqltxn.ErrTxnBusy):
		return &appError{Message: "transaction is busy", Code: http.StatusConflict}
	case kv.IsTxConflict(err):
		return &appError{Error: err, Message: "conflict with another transaction", Code: http.StatusConflict}
	case errors.Is(err, kv.ErrTxnTooLarge):
		return &appError{Error: err, Message: "transaction too large", Code: http.StatusBadRequest}
	case kv.IsTxTimeout(err):
		return &appError{Error: err, Message: "transaction timed out", Code: http.StatusBadRequest}
	}
	return fallback
}

func authorizeTxnBase(ctx context.Context, txnId string, user *utils.UserInfo) (string, *appError) {
	baseID, err := sqltxn.GetTxnBaseID(txnId, user.UserName, user.IsJWTAuth)
	if err != nil {
		return "", txnAppError(err, &appError{Message: err.Error(), Code: http.StatusBadRequest})
	}
	if err := auth.CheckBaseAccess(ctx, baseID, user); err != nil {
		return "", &appError{Message: "permission denied", Code: http.StatusForbidden}
	}
	return baseID, nil
}

func execTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	start, requestStatus := time.Now(), RequestStatusFailed
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	uuid, authErr := authorizeTxnBase(r.Context(), txnId, user)
	if authErr != nil {
		return authErr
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
	if err := sonic.Unmarshal(body, &req); err != nil {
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

	wrpTx, err := sqltxn.StartExec(txnId, user.UserName, user.IsJWTAuth)
	if err != nil {
		return txnAppError(err, &appError{Message: err.Error(), Code: http.StatusBadRequest})
	}
	meta, data, err := func() (_ *sqltypes.OutputMetadata, _ []byte, execErr error) {
		defer func() { wrpTx.FinishExec(execErr) }()

		bases := optimizer.NewBases()
		bases.KV[uuid] = wrpTx.GetBase()
		return RunQuery(r.Context(), bases, "", user.UserName, &req, false, wrpTx.GetTxn())
	}()
	if err != nil {
		var appErr *appError
		switch {
		case
			errors.Is(err, ErrInsertPermissionDenied),
			errors.Is(err, ErrUpdatePermissionDenied),
			errors.Is(err, ErrDeletePermissionDenied),
			errors.Is(err, ErrInsertBaseNotExist),
			errors.Is(err, optimizer.ErrCheckFailure):

			appErr = &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, optimizer.ErrExecCostExceeded):

			var e *optimizer.PlanError
			if errors.As(err, &e) {
				log.Infof("failed to run query %q in base %s by user %s: %v\n%s", req.Sql, uuid, user.UserName, err, e.Explain)
			}
			appErr = &appError{
				Message: "execution cost exceeded",
				Code:    http.StatusBadRequest,
			}

		case errors.Is(err, context.Canceled):
			requestStatus = RequestStatusCanceled
			appErr = &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		case errors.Is(err, context.DeadlineExceeded):
			requestStatus = RequestStatusTimeout
			appErr = &appError{
				Message: err.Error(),
				Code:    http.StatusRequestTimeout,
			}
		default:
			appErr = txnAppError(err, &appError{
				Error:   fmt.Errorf("failed to exec transaction base: %s, err: %w", uuid, err),
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			})

		}
		appErr.Message += ", transaction rolled back"
		return appErr
	}
	writeResponse(rsp, true, meta, data)
	requestStatus = RequestStatusSuccess
	return nil
}

func commitTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	uuid, authErr := authorizeTxnBase(r.Context(), txnId, user)
	if authErr != nil {
		return authErr
	}

	_, err := sqltxn.Commit(txnId, user.UserName, user.IsJWTAuth)
	if err != nil {
		return txnAppError(err, &appError{
			Error:   fmt.Errorf("failed to commit transaction base: %s, err: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		})
	}
	return nil
}

func rollBackTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid txn-id",
		}
	}
	if err := sqltxn.Rollback(txnId, user.UserName, user.IsJWTAuth); err != nil {
		return txnAppError(err, &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError})
	}
	return nil
}
