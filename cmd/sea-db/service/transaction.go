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

	id, err := sqltxn.BeginTxn(kvBase)
	if err != nil {
		kvBase.Close()
		if errors.Is(err, basemanager.ErrIndexBuildInProgress) {
			return &appError{Message: err.Error(), Code: http.StatusConflict}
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

func handleTxnRequest(r *http.Request, allowMissing bool, run func(string, *sqltxn.TxnWrap) *appError) *appError {
	txnId := mux.Vars(r)["txn-id"]
	if txnId == "" {
		return &appError{Message: "invalid txn-id", Code: http.StatusBadRequest}
	}
	wrpTx, err := sqltxn.LookupTxn(txnId)
	if err != nil {
		if allowMissing && errors.Is(err, sqltxn.ErrTxnNotFound) {
			return nil
		}
		return &appError{Message: err.Error(), Code: http.StatusBadRequest}
	}
	return withTxnBaseAccess(r.Context(), wrpTx.GetBase().ID, auth.CheckBaseAccess, func() *appError {
		return run(txnId, wrpTx)
	})
}

func withTxnBaseAccess(ctx context.Context, baseID string, check func(context.Context, string, *utils.UserInfo) error, run func() *appError) *appError {
	user := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if err := check(ctx, baseID, user); err != nil {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}
	return run()
}

func execTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	return handleTxnRequest(r, false, func(_ string, wrpTx *sqltxn.TxnWrap) *appError {
		return execTxn(rsp, r, wrpTx)
	})
}

func execTxn(rsp http.ResponseWriter, r *http.Request, wrpTx *sqltxn.TxnWrap) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	start, requestStatus := time.Now(), RequestStatusFailed
	uuid := wrpTx.GetBase().ID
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

	var meta *sqltypes.OutputMetadata
	var data []byte
	err = wrpTx.WithTxn(func(base *basemanager.Base, tx kv.Txn) error {
		bases := optimizer.NewBases()
		bases.KV[uuid] = base
		var err error
		meta, data, err = RunQuery(r.Context(), bases, "", user.UserName, &req, false, tx)
		return err
	})
	if err != nil {
		switch {
		case
			errors.Is(err, sqltxn.ErrTxnNotFound),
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

		case kv.IsTxConflict(err):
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
	writeResponse(rsp, true, meta, data)
	requestStatus = RequestStatusSuccess
	return nil
}

func commitTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	return handleTxnRequest(r, false, commitTxn)
}

func commitTxn(txnId string, wrpTx *sqltxn.TxnWrap) *appError {
	uuid := wrpTx.GetBase().ID
	_, err := sqltxn.Commit(txnId)
	if err != nil {
		if errors.Is(err, sqltxn.ErrTxnNotFound) {
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		if kv.IsTxConflict(err) {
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
	return nil
}

func rollBackTxnCB(rsp http.ResponseWriter, r *http.Request) *appError {
	return handleTxnRequest(r, true, func(txnId string, _ *sqltxn.TxnWrap) *appError {
		sqltxn.Rollback(txnId)
		return nil
	})
}
