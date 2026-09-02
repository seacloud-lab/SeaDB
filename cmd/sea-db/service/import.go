package service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"

	"github.com/seafileltd/sea-db/cmd/common"
	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

const importBatchSize = 1000

type importResponse struct {
	BaseID       string `json:"base_id"`
	TemplateName string `json:"template_name"`
}

type importTable struct {
	table    *bm.Table
	rowCount int
	maxPK    uint64
}

func importBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	task := &worker.ImportExportTask{
		Ctx:   r.Context(),
		Error: make(chan error, 1),
		Run: func(ctx context.Context) error {
			return doImportBase(w, r)
		},
	}

	if err := worker.EnqueueImportExportTask(task); err != nil {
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

	select {
	case err := <-task.Error:
		if err != nil {
			if appErr, ok := err.(*appError); ok {
				return appErr
			}
			return &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusInternalServerError,
			}
		}
		return nil
	case <-r.Context().Done():
		return &appError{
			Error:   r.Context().Err(),
			Message: "request canceled",
			Code:    http.StatusBadRequest,
		}
	}
}

func doImportBase(w http.ResponseWriter, r *http.Request) *appError {
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	if !strings.HasPrefix(r.Header.Get("Content-Type"), common.ImportExportContentType) {
		return &appError{
			Message: "invalid request: Content-Type must be application/x-ndjson",
			Code:    http.StatusBadRequest,
		}
	}

	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(make([]byte, 1024*1024), 32*1024*1024)

	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return &appError{
				Error:   err,
				Message: "failed to read request body",
				Code:    http.StatusBadRequest,
			}
		}
		return &appError{
			Message: "invalid request: missing metadata header",
			Code:    http.StatusBadRequest,
		}
	}

	var importMeta common.TransferMeta
	if err := sonic.Unmarshal(scanner.Bytes(), &importMeta); err != nil {
		return &appError{
			Error:   err,
			Message: "invalid request: failed to parse metadata",
			Code:    http.StatusBadRequest,
		}
	}
	if importMeta.Meta == nil {
		return &appError{
			Message: "invalid request: missing metadata",
			Code:    http.StatusBadRequest,
		}
	}

	baseID, appErr := importBase(r.Context(), user, importMeta.Meta, scanner)
	if appErr != nil {
		return appErr
	}

	res := encodeJSON(importResponse{BaseID: baseID, TemplateName: importMeta.Meta.ImportTemplateName})
	w.Write(res)

	return nil
}

func importBase(ctx context.Context, user *utils.UserInfo, metadata *common.BaseMetadata, scanner *bufio.Scanner) (string, *appError) {
	var templateInfo *metabase.TemplateInfo
	if metadata.ImportTemplateName != "" {
		info, err := metabase.GetTemplateByName(ctx, metadata.ImportTemplateName)
		if err != nil {
			if errors.Is(err, metabase.ErrTemplateNotFound) {
				return "", &appError{
					Error:   err,
					Message: "template not found",
					Code:    http.StatusBadRequest,
				}
			}
			return "", &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
		templateInfo = info
	}

	baseID, err := newImportBaseID()
	if err != nil {
		return "", &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	success := false
	base, err := createImportBase(ctx, baseID, templateInfo)
	if err != nil {
		return "", &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer func() {
		base.Close()
		if success {
			return
		}
		if err := dropBase(ctx, baseID); err != nil {
			log.Errorf("failed to drop base %s after import failure: %v", baseID, err)
		}
	}()

	if err := auth.BindBase(ctx, baseID, user.UserName); err != nil {
		return "", &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	importTables := make(map[string]*importTable, len(metadata.Tables))
	for _, table := range metadata.Tables {
		t, appErr := createImportTable(ctx, base, table, metadata.TableTemplates)
		if appErr != nil {
			return "", appErr
		}
		importTables[table.Name] = t
	}

	if appErr := importRows(ctx, scanner, importTables); appErr != nil {
		return "", appErr
	}

	for _, t := range importTables {
		if t.rowCount == 0 {
			continue
		}
		if err := t.table.UpdatePrimaryKeySequence(t.maxPK); err != nil {
			err := fmt.Errorf("failed to update primary key sequence for table %s: %w", t.table.Name, err)
			return "", &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	success = true
	return baseID, nil
}

func newImportBaseID() (string, error) {
	for {
		baseID := uuid.NewString()
		base, err := bm.GetBase(baseID, false)
		if err != nil && errors.Is(err, bm.ErrBaseNotExist) {
			return baseID, nil
		}
		if err != nil {
			return "", err
		}
		base.Close()
	}
}

func createImportBase(ctx context.Context, baseID string, info *metabase.TemplateInfo) (*bm.Base, error) {
	if info == nil {
		return bm.CreateBase(ctx, baseID, nil)
	}

	tplInfo := &kv.TemplateInfo{
		TemplateBaseID:  info.ID,
		TemplateName:    info.Name,
		TemplateVersion: info.Version,
	}
	base, err := bm.CreateBase(ctx, baseID, tplInfo)
	if err != nil {
		return nil, err
	}

	if err := metabase.BindBaseToTemplate(ctx, baseID, info); err != nil {
		base.Close()
		kv.Drop(baseID)
		return nil, err
	}

	return base, nil
}

func dropBase(ctx context.Context, baseID string) error {
	if err := kv.Drop(baseID); err != nil {
		return err
	}
	if err := metabase.RemoveBaseTemplateBinding(ctx, baseID); err != nil {
		return err
	}

	if err := auth.UnbindBase(ctx, baseID); err != nil {
		return err
	}
	return nil
}

func createImportTable(ctx context.Context, base *bm.Base, tableMeta *common.TableMetadata, tableTemplates map[string]*common.TableTemplateMetadata) (*importTable, *appError) {
	templateTableName := tableMeta.TemplateTableName
	var tableTemplateMeta *common.TableTemplateMetadata
	if templateTableName == "" && tableTemplates != nil {
		tableTemplateMeta = tableTemplates[tableMeta.Name]
		if tableTemplateMeta != nil {
			templateTableName = tableTemplateMeta.Name
		}
	}

	t := &importTable{}

	if templateTableName != "" {
		if base.TemplateBase == nil {
			msg := fmt.Sprintf("invalid request: table %s references template table %s but base has no template", tableMeta.Name, templateTableName)
			return nil, &appError{
				Message: msg,
				Code:    http.StatusBadRequest,
			}
		}

		templateTable, err := base.TemplateBase.GetTableByName(templateTableName, false, nil)
		if err != nil {
			if errors.Is(err, bm.ErrTableNotExist) {
				msg := fmt.Sprintf("template table %s not found", templateTableName)
				return nil, &appError{
					Error:   err,
					Message: msg,
					Code:    http.StatusBadRequest,
				}
			}
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}

		}

		// verifyTableSchema applies to cases where the imported table was originally not using a template and is being converted to use a specified template.
		if err := verifyTableSchema(templateTable, tableMeta); err != nil {
			return nil, &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}
		}

		tableID, err := base.CreateTableFromTemplate(ctx, tableMeta.Name, templateTableName)
		if err != nil {
			if errors.Is(err, bm.ErrTemplateTableNotAvailable) {
				msg := fmt.Sprintf("template table %s not found", templateTableName)
				return nil, &appError{
					Error:   err,
					Message: msg,
					Code:    http.StatusBadRequest,
				}
			}
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		table, err := base.GetTableByID(tableID, true, nil)
		if err != nil {
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		customColumns, err := getCustomColumns(tableMeta, tableTemplateMeta)
		if err != nil {
			return nil, &appError{
				Error:   err,
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		if len(customColumns) > 0 {
			if err := table.AddCustomColumns(customColumns); err != nil {
				return nil, &appError{
					Error:   err,
					Message: "internal server error",
					Code:    http.StatusInternalServerError,
				}
			}
		}

		t.table = table
		return t, nil
	}

	columns := make([]*sqltypes.Column, 0, len(tableMeta.Columns))
	columns = append(columns, tableMeta.Columns...)

	tableID, err := base.CreateTableWithColumns(tableMeta.Name, "", columns)
	if err != nil {
		if errors.Is(err, bm.ErrTableExist) {
			msg := fmt.Sprintf("table %s already exists", tableMeta.Name)
			return nil, &appError{
				Error:   err,
				Message: msg,
				Code:    http.StatusBadRequest,
			}
		}
		return nil, &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	table, err := base.GetTableByID(tableID, true, nil)
	if err != nil {
		return nil, &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	for _, idx := range tableMeta.Indexes {
		if err := table.CreateIndex(ctx, idx.Unique, idx.Columns); err != nil {
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}

	t.table = table
	return t, nil
}

func getCustomColumns(tableMeta *common.TableMetadata, tableTemplateMeta *common.TableTemplateMetadata) ([]*sqltypes.Column, error) {
	customColumnsByName := make(map[string]*sqltypes.Column)
	columnsByName := make(map[string]*sqltypes.Column)
	for _, col := range tableMeta.Columns {
		columnsByName[col.Name] = col
	}

	columns := make([]*sqltypes.Column, 0, len(tableMeta.CustomColumns))
	for _, col := range tableMeta.CustomColumns {
		customColumnsByName[col.Name] = col
		columns = append(columns, col)
	}

	if tableTemplateMeta != nil {
		for _, colName := range tableTemplateMeta.CustomColumns {
			if _, ok := customColumnsByName[colName]; ok {
				continue
			}
			col, ok := columnsByName[colName]
			if !ok {
				return nil, fmt.Errorf("no such column %s", colName)
			}
			columns = append(columns, col)
		}
	}

	return columns, nil
}

// verifyTableSchema checks that the metadata columns of a table match the
// effective columns of its template table.
func verifyTableSchema(table *bm.Table, tm *common.TableMetadata) error {
	if len(table.Columns) != len(tm.Columns)+1 {
		return fmt.Errorf("table %s schema does not match template table: column count mismatch", tm.Name)
	}
	for _, cm := range tm.Columns {
		col, ok := table.ColumnsByName[cm.Name]
		if !ok {
			return fmt.Errorf("table %s schema does not match template table: missing column %s", tm.Name, cm.Name)
		}
		if col.Type != cm.Type {
			return fmt.Errorf("table %s schema does not match template table: column %s type mismatch", tm.Name, cm.Name)
		}
	}
	return nil
}

// importRows parses table and row information from the JSONL file, then batch-inserts the rows into the tables.
func importRows(ctx context.Context, scanner *bufio.Scanner, importTables map[string]*importTable) *appError {
	var (
		currentTable *importTable
		pks          []uint64
		rows         []sqltypes.Row
	)

	flush := func() *appError {
		if currentTable == nil || len(rows) == 0 {
			return nil
		}

		if err := currentTable.table.InsertRowsWithPK(ctx, pks, rows, nil); err != nil {
			return &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		currentTable.rowCount += len(rows)
		for _, pk := range pks {
			if pk > currentTable.maxPK {
				currentTable.maxPK = pk
			}
		}

		pks = pks[:0]
		rows = rows[:0]
		return nil
	}

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var lineObj struct {
			Table string         `json:"table"`
			Row   map[string]any `json:"row"`
			Done  *bool          `json:"done"`
		}
		if err := sonic.Unmarshal(line, &lineObj); err != nil {
			return &appError{
				Error:   err,
				Message: "invalid request: failed to parse json",
				Code:    http.StatusBadRequest,
			}
		}

		// read imported table name.
		if lineObj.Table != "" {
			if appErr := flush(); appErr != nil {
				return appErr
			}
			t, ok := importTables[lineObj.Table]
			if !ok {
				return &appError{
					Message: fmt.Sprintf("no such table %s", lineObj.Table),
					Code:    http.StatusBadRequest,
				}
			}
			currentTable = t
			continue
		}

		// read done marker, just ignore this line.
		if lineObj.Done != nil && *lineObj.Done {
			continue
		}

		if currentTable == nil {
			return &appError{
				Message: "invalid request: missing table",
				Code:    http.StatusBadRequest,
			}
		}

		// read imported table rows.
		if lineObj.Row == nil {
			return &appError{
				Message: "invalid request: missing row",
				Code:    http.StatusBadRequest,
			}
		}

		row, pk, appErr := parseImportRow(currentTable.table, lineObj.Row)
		if appErr != nil {
			return appErr
		}
		pks = append(pks, pk)
		rows = append(rows, row)

		if len(rows) >= importBatchSize {
			if appErr := flush(); appErr != nil {
				return appErr
			}
		}
	}

	if appErr := flush(); appErr != nil {
		return appErr
	}

	if err := scanner.Err(); err != nil {
		return &appError{
			Error:   err,
			Message: "failed to read request body",
			Code:    http.StatusBadRequest,
		}
	}

	return nil
}

func parseImportRow(table *bm.Table, rowData map[string]any) (sqltypes.Row, uint64, *appError) {
	pkVal, ok := rowData["_pk"]
	if !ok {
		return nil, 0, &appError{
			Message: "missing _pk",
			Code:    http.StatusBadRequest,
		}
	}

	if f, ok := pkVal.(float64); ok {
		if f > float64(math.MaxInt64) {
			return nil, 0, &appError{
				Message: "invalid _pk",
				Code:    http.StatusBadRequest,
			}
		}
	}

	pk, ok := sqltypes.ToInt64(pkVal)
	if !ok || pk < 0 {
		return nil, 0, &appError{
			Message: "invalid _pk",
			Code:    http.StatusBadRequest,
		}
	}

	row := make(sqltypes.Row, len(rowData))
	for name, val := range rowData {
		if name == "_pk" {
			continue
		}
		col, ok := table.ColumnsByName[name]
		if !ok {
			msg := fmt.Sprintf("no such column %s", name)
			return nil, 0, &appError{
				Message: msg,
				Code:    http.StatusBadRequest,
			}
		}
		val, err := bm.ConvertValue(col, val, false)
		if err != nil {
			msg := fmt.Sprintf("column %s has %s", col.Name, err)
			return nil, 0, &appError{
				Error:   err,
				Message: msg,
				Code:    http.StatusBadRequest,
			}
		}
		row[col.Key] = val
	}

	return row, uint64(pk), nil
}
