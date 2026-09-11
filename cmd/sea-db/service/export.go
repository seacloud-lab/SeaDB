package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/common"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/bytedance/sonic"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

func exportBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	task := &worker.ImportExportTask{
		Error: make(chan *appError, 1),
		Run: func() *appError {
			return doExportBase(w, r)
		},
	}

	if err := worker.EnqueueExportTask(task); err != nil {
		if errors.Is(err, worker_pool.ErrQueueOverflow) {
			return &appError{
				Error:   err,
				Message: "too many requests, please try again later",
				Code:    http.StatusServiceUnavailable,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	appErr := <-task.Error
	return appErr
}

func doExportBase(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		err := fmt.Errorf("failed to get base %s: %w", uuid, err)
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer base.Close()

	w.Header().Set("Content-Type", common.ImportExportContentType)

	rtx, err := base.NewReadTx()
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer rtx.Close()

	tables, err := base.GetTables(rtx)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	exportMeta, err := buildExportMetadata(base, tables)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	if err := writeJSONL(r.Context(), w, exportMeta); err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		if err := writeJSONL(r.Context(), w, common.ExportTableName{Table: table.Name}); err != nil {
			log.Errorf("failed to export table %s: %v", table.Name, err)
			return nil
		}
		if err := exportTableRows(r.Context(), w, table, rtx); err != nil {
			log.Errorf("failed to export rows in table %s: %v", table.Name, err)
			return nil
		}
	}

	if err := writeJSONL(r.Context(), w, common.ExportDone{Done: true}); err != nil {
		log.Errorf("failed to write export done: %v", err)
		return nil
	}

	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	return nil
}

// buildExportMetadata formats the base metadata, including metadata definitions for all tables.
func buildExportMetadata(base *bm.Base, tables []*bm.Table) (*common.TransferMeta, error) {
	metadata := &common.BaseMetadata{
		BaseID: base.ID,
		Tables: make([]*common.TableMetadata, 0, len(tables)),
	}

	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		templateName, templateTableName, err := getTemplateTableInfo(base, table)
		if err != nil {
			return nil, err
		}
		indexes, err := buildExportIndexes(table)
		if err != nil {
			return nil, err
		}
		metadata.Tables = append(metadata.Tables, &common.TableMetadata{
			Name:                   table.Name,
			ExportTemplateBaseName: templateName,
			TemplateTableName:      templateTableName,
			Columns:                buildExportColumns(table),
			CustomColumns:          buildExportCustomColumns(table),
			Indexes:                indexes,
		})
	}

	return &common.TransferMeta{
		Meta: metadata,
	}, nil
}

func getTemplateTableInfo(base *bm.Base, table *bm.Table) (string, string, error) {
	if !table.IsBoundTable() {
		return "", "", nil
	}

	tplBase, err := bm.GetBase(table.TemplateBaseID, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			return "", "", nil
		}
		return "", "", err
	}
	defer tplBase.Close()

	tplTable, err := tplBase.GetTableByID(table.TemplateTableID, false, nil)
	if err != nil {
		if errors.Is(err, bm.ErrTableNotExist) {
			return "", "", nil
		}
		return "", "", err
	}
	return tplBase.TemplateName(), tplTable.Name, nil
}

func buildExportColumns(table *bm.Table) []*sqltypes.Column {
	columns := make([]*sqltypes.Column, 0, len(table.Columns))
	for _, col := range table.Columns {
		if col.Key == "_pk" {
			continue
		}
		columns = append(columns, col)
	}
	return columns
}

func buildExportCustomColumns(table *bm.Table) []*sqltypes.Column {
	columns := make([]*sqltypes.Column, 0, len(table.CustomColumns))
	columns = append(columns, table.CustomColumns...)

	return columns
}

func buildExportIndexes(table *bm.Table) ([]*common.IndexMetadata, error) {
	indexes := make([]*common.IndexMetadata, 0, len(table.Indexes))
	for _, idx := range table.Indexes {
		if idx.IsPrimaryKey() {
			continue
		}
		columns := make([]string, 0, len(idx.ColumnKeys))
		for _, key := range idx.ColumnKeys {
			if col, ok := table.ColumnsByKey[key]; ok {
				columns = append(columns, col.Name)
			} else {
				return nil, fmt.Errorf("no such column key %s in index %s", key, idx.Id)
			}
		}
		indexes = append(indexes, &common.IndexMetadata{Columns: columns, Unique: idx.Unique})
	}
	return indexes, nil
}

// exportTableRows exports all row data, including primary keys and chunk data.
func exportTableRows(ctx context.Context, w http.ResponseWriter, table *bm.Table, rtx kv.Txn) error {
	chunkedColumnIndex := bm.BuildChunkedColumnIndex(table.Columns)
	rowMeta := table.NewKVRowMeta(nil, chunkedColumnIndex)

	columnKeys := make([]string, 0, len(table.Columns))
	columnNames := make([]string, 0, len(table.Columns))

	for _, col := range table.Columns {
		columnKeys = append(columnKeys, col.Key)
		columnNames = append(columnNames, col.Name)
	}

	it := table.ScanKVRows(rowMeta, rtx)
	for row := range it.Range() {
		outRow := make(map[string]any, len(table.Columns)+1)

		values, err := row.GetColumns(columnKeys)
		if err != nil {
			return err
		}

		for i, colName := range columnNames {
			outRow[colName] = values[i]
		}
		outRow["_pk"] = row.PrimaryKey()

		if err := writeJSONL(ctx, w, common.ExportRowData{Row: outRow}); err != nil {
			return err
		}
	}

	return it.Error()
}

func writeJSONL(ctx context.Context, w http.ResponseWriter, v any) error {
	select {
	case <-ctx.Done():
		return context.Canceled
	default:

	}
	data, err := sonic.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	_, err = w.Write(data)
	return err
}
