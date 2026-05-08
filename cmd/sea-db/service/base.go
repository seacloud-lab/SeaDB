package service

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
)

func createMetabaseCB(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	err := metabase.SetupMetabase()
	if err != nil {
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	return nil
}

func statsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	statsInfo, err := metabase.StatsAllBases()
	if err != nil {
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := sonic.Marshal(statsInfo)
	if err != nil {
		err := fmt.Errorf("failed to convert stats info to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

func statsBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	queries := r.URL.Query()

	orderBy := queries.Get("order-by")
	asc, _ := strconv.ParseInt(queries.Get("asc"), 10, 64)
	offset, _ := strconv.ParseInt(queries.Get("offset"), 10, 64)
	limit, _ := strconv.ParseInt(queries.Get("limit"), 10, 64)

	bases, err := metabase.ListBases(orderBy, int(asc), int(offset), int(limit))
	if err != nil {
		err := fmt.Errorf("failed to list all bases: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := sonic.Marshal(bases)
	if err != nil {
		err := fmt.Errorf("failed to convert bases to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

func statsOneBaseCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	info, err := metabase.StatsOneBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to stats base %s: %v", uuid, err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	jsonstr, err := sonic.Marshal(info)
	if err != nil {
		err := fmt.Errorf("failed to convert base info to json: %v", err)
		return &appError{Error: err, Code: http.StatusInternalServerError}
	}

	rsp.Write([]byte(jsonstr))
	return nil
}

type metadataResponse struct {
	Tables  []*bm.Table `json:"tables"`
	Storage int64       `json:"storage,string"`
}

func getMetadataCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)

	metadataRes, err := getTablesMetadata(uuid, jwtToken)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	data, _ := sonic.Marshal(metadataRes)
	rsp.Write(data)
	return nil
}

func getTablesMetadata(uuid, token string) (*metadataResponse, error) {
	res := new(metadataResponse)

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		return nil, err
	}
	defer base.Close()
	res.Storage, err = base.Size()
	if err != nil {
		return nil, err
	}

	rtx, err := base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()
	tables, err := base.GetTables(rtx)
	if err != nil {
		return nil, err
	}

	for _, t := range tables {
		if !t.IsDeleted {
			res.Tables = append(res.Tables, t)
		}
	}
	return res, nil
}

func deleteBaseCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	base, err := bm.GetBase(uuid, false)
	if err == nil {
		defer base.Close()
	}

	if errors.Is(err, bm.ErrBaseNotExist) {
		return nil
	}

	return removeBaseLocal(rsp, uuid)

}

func removeBaseLocal(rsp http.ResponseWriter, uuid string) *appError {
	err := fkv.DropBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete base %s: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	err = metabase.RemoveBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete record for base %s in metabase: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	if option.Backup.DtableStorageServerUrl == "" {
		rsp.WriteHeader(http.StatusOK)
		return nil
	}

	code, data, err := removeBackups(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete backups %s: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	} else if code != http.StatusOK {
		err := fmt.Errorf("bad response for removing backups: %v", code)
		return &appError{Error: err, Message: string(data), Code: code}
	}
	rsp.Write(data)
	return nil
}

func createBaseCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(req.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	var kvBase *bm.Base

	kvBase, err = bm.GetBase(uuid, false)
	if err == nil {
		defer kvBase.Close()
		return nil
	}
	if !errors.Is(err, bm.ErrBaseNotExist) {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	kvBase, err = bm.GetBase(uuid, true)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close()

	return nil
}

type UpdateBaseRowCountResponse struct {
	Success bool `json:"success"`
}

func updateBaseRowCountCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	_, err := tokenVerifier.Verify(jwtToken, uuid)
	if err != nil {
		return &appError{
			Message: "invalid token",
			Code:    http.StatusForbidden,
		}
	}

	res := UpdateBaseRowCountResponse{}

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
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

	tables, err := base.GetTables(nil)
	if err != nil {
		return &appError{
			Error:   fmt.Errorf("failed to get tables: %w", err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	for _, table := range tables {
		bm.RecalculateRowCountChannel <- &bm.UpdateRowCountTask{BaseId: uuid, TableId: table.Id}
	}

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}
