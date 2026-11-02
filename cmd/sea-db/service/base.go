package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	genuuid "github.com/google/uuid"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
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
			Message: "permission denied",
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
			Message: "permission denied",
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

	metadataRes, err := getTablesMetadata(uuid, "")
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

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return nil
		}
		return &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	if base.IsTemplate() {
		return &appError{
			Message: "deleting template base is not supported",
			Code:    http.StatusBadRequest,
		}
	}

	return removeBaseLocal(req.Context(), rsp, uuid)

}

func removeBaseLocal(ctx context.Context, rsp http.ResponseWriter, uuid string) *appError {
	err := kv.Drop(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete base %s: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	if err := metabase.RemoveBaseTemplateBindings(ctx, uuid); err != nil {
		log.Errorf("failed to remove template binding for base %s: %v", uuid, err)
	}

	if err := metabase.RemoveBaseNameByID(ctx, uuid); err != nil {
		log.Errorf("failed to remove base name for base %s: %v", uuid, err)
	}

	err = metabase.RemoveBase(uuid)
	if err != nil {
		err := fmt.Errorf("failed to delete record for base %s in metabase: %w", uuid, err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	err = auth.UnbindBase(ctx, uuid)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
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

type CreateBaseRequest struct {
	Name string `json:"name"`
}

func createBaseCB(rsp http.ResponseWriter, req *http.Request) *appError {
	uuid := mux.Vars(req)["dtable-uuid"]
	user := req.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	var createReq CreateBaseRequest
	body, err := io.ReadAll(req.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	if len(body) > 0 {
		err = sonic.Unmarshal(body, &createReq)
		if err != nil {
			err = fmt.Errorf("failed to unmarshal json: %w", err)
			return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
		}
	}

	baseName := createReq.Name

	if baseName != "" {
		if err := utils.ValidateBaseName(baseName); err != nil {
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}

		existingID, err := metabase.GetBaseIDByName(req.Context(), baseName)
		if err != nil && !errors.Is(err, metabase.ErrBaseNameNotFound) {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		if existingID != "" {
			return &appError{
				Message: "base name already exists",
				Code:    http.StatusBadRequest,
			}
		}
	}

	kvBase, err := bm.GetBase(uuid, false)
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

	success := false
	defer func() {
		kvBase.Close()
		if success {
			return
		}

		if err := kv.Drop(uuid); err != nil {
			log.Errorf("failed to remove base %s after creation failure: %v", uuid, err)
		}
	}()

	if baseName != "" {
		err = metabase.AddBaseName(req.Context(), baseName, uuid)
		if err != nil {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	err = auth.BindBase(req.Context(), uuid, user.UserName)
	if err != nil {
		if baseName != "" {
			if err := metabase.RemoveBaseNameByID(req.Context(), uuid); err != nil {
				log.Errorf("failed to delete base name by id %s: %v", uuid, err)
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	success = true

	return nil
}

type UpdateBaseRowCountResponse struct {
	Success bool `json:"success"`
}

func updateBaseRowCountCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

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

type UpdateBaseOwnerRequest struct {
	UserName string `json:"username"`
}

type UpdateBaseOwnerResponse struct {
	Success bool `json:"success"`
}

func updateBaseOwnerCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	uuid := mux.Vars(r)["dtable-uuid"]

	req := UpdateBaseOwnerRequest{}
	res := UpdateBaseOwnerResponse{}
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

	err = auth.UpdateBaseOwner(r.Context(), uuid, req.UserName)
	if err != nil {
		if errors.Is(err, auth.ErrUserNotExists) {
			return &appError{
				Error:   err,
				Message: "invalid request: user not exists",
				Code:    http.StatusBadRequest,
			}
		}
		err := fmt.Errorf("failed to update base owner: %w", err)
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

type UpdateBaseIDRequest struct {
	NewBaseID string `json:"base_id"`
}

type UpdateBaseIDResponse struct {
	Success bool `json:"success"`
}

func updateBaseIDCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	uuid := mux.Vars(r)["dtable-uuid"]

	req := UpdateBaseIDRequest{}
	res := UpdateBaseIDResponse{}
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
	if err := genuuid.Validate(req.NewBaseID); err != nil {
		return &appError{Error: err, Message: "invalid request: invalid base id", Code: http.StatusBadRequest}
	}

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

	if base.IsTemplate() {
		return &appError{
			Message: "updating template base id is not supported",
			Code:    http.StatusBadRequest,
		}
	}

	if err := base.UpdateBaseID(req.NewBaseID); err != nil {
		if errors.Is(err, bm.ErrBaseExist) {
			return &appError{
				Error:   err,
				Message: "base already exists",
				Code:    http.StatusBadRequest,
			}

		}
		return &appError{
			Error:   fmt.Errorf("failed to update base id %s to %s: %w", uuid, req.NewBaseID, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if err := auth.UpdateBaseID(r.Context(), uuid, req.NewBaseID); err != nil {
		err := fmt.Errorf("base id was updated from %s to %s, but failed to update user base metadata: %w", uuid, req.NewBaseID, err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if err := metabase.UpdateTableTemplateBindingBaseID(r.Context(), uuid, req.NewBaseID); err != nil {
		err := fmt.Errorf("base id was updated from %s to %s, but failed to update template binding metadata: %w", uuid, req.NewBaseID, err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if err := metabase.UpdateBaseNameBaseID(r.Context(), uuid, req.NewBaseID); err != nil {
		err := fmt.Errorf("base id was updated from %s to %s, but failed to update base name metadata: %w", uuid, req.NewBaseID, err)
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

type UpdateBaseNameRequest struct {
	NewName string `json:"name"`
}

type UpdateBaseNameResponse struct {
	Success bool `json:"success"`
}

func updateBaseNameCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	req := UpdateBaseNameRequest{}
	res := UpdateBaseNameResponse{}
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

	baseName := req.NewName
	if err := utils.ValidateBaseName(baseName); err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}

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

	if err := metabase.SetBaseName(r.Context(), uuid, baseName); err != nil {
		if errors.Is(err, metabase.ErrBaseNameAlreadyExists) {
			return &appError{
				Error:   err,
				Message: "base name already exists",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   fmt.Errorf("failed to set base name for %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Success = true
	rsp.Write(encodeJSON(res))

	return nil
}

type ResolveBaseResponse struct {
	BaseID string `json:"base_id"`
}

func resolveBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	baseName := r.URL.Query().Get("name")
	if baseName == "" {
		return &appError{
			Code:    http.StatusBadRequest,
			Message: "base name is required",
		}
	}

	// appHandler already resolves the name before authenticating.
	baseID := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo).BaseID

	w.Header().Set("Content-Type", "application/json")

	res := ResolveBaseResponse{
		BaseID: baseID,
	}
	w.Write(encodeJSON(res))

	return nil
}

func clearBaseNameCacheCB(w http.ResponseWriter, r *http.Request) *appError {
	metabase.ClearBaseNameCache()

	w.WriteHeader(http.StatusOK)
	return nil
}
