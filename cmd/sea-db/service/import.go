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
	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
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
	BaseID string `json:"base_id"`
}

type importTable struct {
	autoLinkColumns []*sqltypes.Column
	ignoredColumns  map[string]struct{}
	table           *bm.Table
	rowCount        int
	maxPK           uint64
}

func importBaseCB(w http.ResponseWriter, r *http.Request) *appError {
	task := &worker.ImportExportTask{
		Error: make(chan *appError, 1),
		Run: func() *appError {
			return doImportBase(w, r)
		},
	}

	if err := worker.EnqueueImportTask(task); err != nil {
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

	res := encodeJSON(importResponse{BaseID: baseID})
	w.Write(res)

	return nil
}

func importBase(ctx context.Context, user *utils.UserInfo, metadata *common.BaseMetadata, scanner *bufio.Scanner) (string, *appError) {
	baseID, err := newImportBaseID()
	if err != nil {
		return "", &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	success := false
	base, err := bm.GetBase(baseID, true)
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
		t, appErr := createImportTable(ctx, user.UserName, base, table)
		if appErr != nil {
			return "", appErr
		}
		importTables[table.Name] = t
	}
	// All stored schemas must exist before validating auto-links.
	for _, imported := range importTables {
		if len(imported.autoLinkColumns) == 0 {
			continue
		}
		table, err := base.GetTableByID(imported.table.Id, true, nil)
		if err != nil {
			return "", &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusBadRequest,
			}
		}

		err = table.AddColumns(imported.autoLinkColumns, true)
		if err != nil {
			return "", &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusBadRequest,
			}
		}

		err = table.SaveMetadata(true)
		if err != nil {
			return "", &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusBadRequest,
			}
		}

		imported.table = table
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

func dropBase(ctx context.Context, baseID string) error {
	if err := kv.Drop(baseID); err != nil {
		return err
	}
	if err := metabase.RemoveBaseTemplateBindings(ctx, baseID); err != nil {
		return err
	}

	if err := auth.UnbindBase(ctx, baseID); err != nil {
		return err
	}
	return nil
}

func createImportTable(ctx context.Context, username string, base *bm.Base, tableMeta *common.TableMetadata) (*importTable, *appError) {
	templateTableName := tableMeta.TemplateTableName

	t := &importTable{ignoredColumns: make(map[string]struct{})}
	// Standalone imports preserve table IDs/column keys and restore auto-links after all
	// stored schemas exist. Template imports cannot inherit auto-link definitions.
	filteredMeta := *tableMeta
	filteredMeta.Columns = make([]*sqltypes.Column, 0, len(tableMeta.Columns))
	for _, column := range tableMeta.Columns {
		if sqltypes.IsVirtual(column.Type) {
			t.ignoredColumns[column.Name] = struct{}{}
			if templateTableName == "" {
				t.autoLinkColumns = append(t.autoLinkColumns, column.Copy())
			}
			continue
		}
		filteredMeta.Columns = append(filteredMeta.Columns, column.Copy())
	}
	filteredMeta.CustomColumns = nil
	for _, column := range tableMeta.CustomColumns {
		if _, ignored := t.ignoredColumns[column.Name]; !ignored && !sqltypes.IsVirtual(column.Type) {
			filteredMeta.CustomColumns = append(filteredMeta.CustomColumns, column)
		}
	}
	filteredMeta.CustomColumnNames = nil
	for _, name := range tableMeta.CustomColumnNames {
		if _, ignored := t.ignoredColumns[name]; !ignored {
			filteredMeta.CustomColumnNames = append(filteredMeta.CustomColumnNames, name)
		}
	}
	tableMeta = &filteredMeta

	if templateTableName != "" {
		tplInfo, err := metabase.GetDefaultTemplateByUser(ctx, username)
		if err != nil {
			if errors.Is(err, metabase.ErrTemplateNotFound) {
				return nil, &appError{
					Message: fmt.Sprintf("no default template set for user %s", username),
					Code:    http.StatusBadRequest,
				}
			}
			err = fmt.Errorf("failed to get default template: %w", err)
			return nil, &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
		}

		templateBase, err := bm.GetBase(tplInfo.ID, false)
		if err != nil {
			return nil, &appError{
				Error:   err,
				Message: fmt.Sprintf("template base %s not found", tplInfo.ID),
				Code:    http.StatusBadRequest,
			}
		}
		defer templateBase.Close()

		templateTable, err := templateBase.GetTableByName(templateTableName, false, nil)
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

		tableID, err := base.CreateTableFromTemplate(ctx, tableMeta.Name, tplInfo.ID, templateTableName)
		if err != nil {
			if errors.Is(err, bm.ErrExplicitTxnInProgress) {
				return nil, &appError{Message: bm.ErrExplicitTxnInProgress.Error(), Code: http.StatusConflict}
			}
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

		if err := metabase.BindTableToTemplate(ctx, base.ID, tableID, tplInfo.ID, table.TemplateTableID); err != nil {
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}

		customColumns, err := getCustomColumns(tableMeta)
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

	tableID, err := base.ImportTableWithColumns(tableMeta.Name, tableMeta.ID, columns)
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

func getCustomColumns(tableMeta *common.TableMetadata) ([]*sqltypes.Column, error) {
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

	for _, colName := range tableMeta.CustomColumnNames {
		if _, ok := customColumnsByName[colName]; ok {
			continue
		}
		col, ok := columnsByName[colName]
		if !ok {
			return nil, fmt.Errorf("no such column %s", colName)
		}
		columns = append(columns, col)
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

		for columnName := range currentTable.ignoredColumns {
			delete(lineObj.Row, columnName)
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
