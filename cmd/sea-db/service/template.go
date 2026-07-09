package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

type TemplateTableSpec struct {
	Name    string             `json:"name"`
	Columns []*sqltypes.Column `json:"columns"`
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

	tplID, err := createTemplateBase(r.Context(), req.Name, req.Tables, req.Indexes)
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
func createTemplateBase(ctx context.Context, name string, tables []*TemplateTableSpec, indexes []*TemplateIndexSpec) (string, error) {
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

	base, err := bm.GetBase(baseID, true)
	if err != nil {
		return "", err
	}
	defer base.Close()

	for _, tableSpec := range tables {
		tableId, err := base.CreateTable(tableSpec.Name)
		if err != nil {
			fkv.DropBase(baseID)
			return "", fmt.Errorf("failed to create table %s: %w", tableSpec.Name, err)
		}

		table, err := base.GetTableByID(tableId, false, nil)
		if err != nil {
			fkv.DropBase(baseID)
			return "", fmt.Errorf("failed to get table %s: %w", tableId, err)
		}

		err = table.AddColumns(tableSpec.Columns)
		if err != nil {
			fkv.DropBase(baseID)
			return "", fmt.Errorf("failed to add columns: %w", err)
		}

		err = table.SaveMetadata(true)
		if err != nil {
			fkv.DropBase(baseID)
			return "", err
		}
	}

	for _, indexSpec := range indexes {
		table, err := base.GetTableByName(indexSpec.TableName, true, nil)
		if err != nil {
			fkv.DropBase(baseID)
			return "", err
		}
		if err := table.CreateIndex(ctx, indexSpec.Unique, indexSpec.Columns); err != nil {
			fkv.DropBase(baseID)
			return "", err
		}
	}

	baseTemplate := &bm.BaseTemplate{
		IsTemplate:      true,
		TemplateBaseID:  baseID,
		TemplateName:    name,
		TemplateVersion: 1,
	}
	if err := base.ApplyTemplate(ctx, baseTemplate); err != nil {
		fkv.DropBase(baseID)
		return "", err
	}

	if _, err := metabase.CreateTemplateMeta(ctx, baseID, name, 1); err != nil {
		fkv.DropBase(baseID)
		return "", err
	}

	return baseID, nil
}

type TemplateListRequest struct {
	Offset int `json:"offset"`
	Limit  int `json:"limit"`
}

func listTemplatesCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	req := TemplateListRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = sonic.Unmarshal(body, &req)
	if err != nil {
		req.Limit = 100
	}

	items, err := metabase.ListTemplates(r.Context(), req.Offset, req.Limit)
	if err != nil {
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	rsp.Write(encodeJSON(items))
	return nil
}

type GetTemplateRequest struct {
	Name string `json:"name"`
}
type GetTemplateResponse struct {
	ID      string      `json:"id"`
	Name    string      `json:"name"`
	Version int         `json:"version,omitempty"`
	Tables  []*bm.Table `json:"tables"`
}

func getTemplateInfoCB(rsp http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.IsDBAdmin {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	req := GetTemplateRequest{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err := fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse json",
			Code:    http.StatusBadRequest,
		}
	}
	err = sonic.Unmarshal(body, &req)
	if err != nil {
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

	info, err := metabase.GetTemplateByName(r.Context(), req.Name)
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

	templateBase, err := bm.GetBase(info.ID, false)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer templateBase.Close()

	tables, err := templateBase.GetTables(nil)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	res := GetTemplateResponse{
		ID:      info.ID,
		Name:    info.Name,
		Version: info.Version,
		Tables:  tables,
	}

	rsp.Write(encodeJSON(res))
	return nil
}
