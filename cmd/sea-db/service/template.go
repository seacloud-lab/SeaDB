package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	log "github.com/sirupsen/logrus"
)

type TemplateTableIndexSpec struct {
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique"`
}

type TemplateTableSpec struct {
	Name    string                    `json:"name"`
	Columns []*sqltypes.Column        `json:"columns"`
	Indexes []*TemplateTableIndexSpec `json:"indexes"`
}

type TemplateIndexSpec struct {
	TableName string   `json:"table_name"`
	Columns   []string `json:"columns"`
	Unique    bool     `json:"unique"`
}

type CreateTemplateRequest struct {
	Name    string               `json:"name"`
	Tables  []*TemplateTableSpec `json:"tables"`
	Indexes []*TemplateIndexSpec `json:"indexes"`
}

type CreateTemplateResponse struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

func createTemplateCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{
			Message: "permission denied",
			Code:    http.StatusForbidden,
		}
	}

	req := CreateTemplateRequest{}
	res := CreateTemplateResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if err := sonic.Unmarshal(body, &req); err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}

	if req.Name == "" {
		return &appError{
			Message: "invalid request: missing template name",
			Code:    http.StatusBadRequest,
		}
	}

	_, err = metabase.GetTemplateByName(r.Context(), req.Name)
	if err == nil {
		return &appError{
			Message: "template already exists",
			Code:    http.StatusBadRequest,
		}
	}
	if err != nil && !errors.Is(err, metabase.ErrTemplateNotFound) {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	tplID, err := createTemplateBase(r.Context(), user.UserName, req.Name, req.Tables, req.Indexes)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res.Name = req.Name
	res.ID = tplID
	rsp.Write(encodeJSON(res))
	return nil
}

// createTemplateBase builds a dedicated template base from API specs.
// tables/indexes describe the template metadata to persist.
func createTemplateBase(ctx context.Context, username, name string, tables []*TemplateTableSpec, indexes []*TemplateIndexSpec) (string, error) {
	baseID := uuid.NewString()

	for {
		base, err := bm.GetBase(baseID, false)
		if err != nil && errors.Is(err, bm.ErrBaseNotExist) {
			break
		}
		if err != nil {
			return "", err
		}

		base.Close()
		baseID = uuid.NewString()
		continue
	}

	tplInfo := &kv.TemplateInfo{
		TemplateBaseName: name,
	}

	base, err := bm.CreateBase(ctx, baseID, tplInfo)
	if err != nil {
		return "", err
	}
	success := false
	defer func() {
		base.Close()
		if success {
			return
		}
		if err := kv.Drop(baseID); err != nil {
			log.Errorf("failed to remove template base %s after creation failure: %v", baseID, err)
		}
	}()

	for _, tableSpec := range tables {
		tableId, err := base.CreateTable(tableSpec.Name)
		if err != nil {
			return "", fmt.Errorf("failed to create table %s: %w", tableSpec.Name, err)
		}

		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			return "", fmt.Errorf("failed to get table %s: %w", tableId, err)
		}

		err = table.AddColumns(tableSpec.Columns, true)
		if err != nil {
			return "", fmt.Errorf("failed to add columns: %w", err)
		}

		err = table.SaveMetadata(true)
		if err != nil {
			return "", err
		}

		for _, idxSpec := range tableSpec.Indexes {
			if err := table.CreateIndex(ctx, idxSpec.Unique, idxSpec.Columns); err != nil {
				return "", fmt.Errorf("failed to create index on table %s: %w", tableSpec.Name, err)
			}
		}
	}

	for _, indexSpec := range indexes {
		table, err := base.GetTableByName(indexSpec.TableName, true, nil)
		if err != nil {
			return "", err
		}
		if err := table.CreateIndex(ctx, indexSpec.Unique, indexSpec.Columns); err != nil {
			return "", err
		}
	}

	if _, err := metabase.CreateTemplateMeta(ctx, baseID, name, username, false); err != nil {
		return "", err
	}

	success = true

	return baseID, nil
}

func listTemplatesCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	queries := r.URL.Query()
	offset, _ := strconv.Atoi(queries.Get("offset"))
	limit, err := strconv.Atoi(queries.Get("limit"))
	if err != nil {
		limit = 100
	}

	items, err := metabase.ListTemplates(r.Context(), offset, limit)
	if err != nil {
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp.Write(encodeJSON(items))
	return nil
}

type GetTemplateResponse struct {
	ID      string      `json:"id"`
	Name    string      `json:"name"`
	Version int64       `json:"version,omitempty"`
	Tables  []*bm.Table `json:"tables"`
}

func getTemplateInfoCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	name := r.URL.Query().Get("name")
	if name == "" {
		return &appError{
			Message: "invalid request: missing template name",
			Code:    http.StatusBadRequest,
		}
	}

	info, err := metabase.GetTemplateByName(r.Context(), name)
	if err != nil {
		if errors.Is(err, metabase.ErrTemplateNotFound) {
			return &appError{
				Message: "template not found",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	metadataRes, err := getTablesMetadata(info.ID, "")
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

	res := GetTemplateResponse{
		ID:     info.ID,
		Name:   info.Name,
		Tables: metadataRes.Tables,
	}
	rsp.Write(encodeJSON(res))
	return nil
}
