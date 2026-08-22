package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/mux"

	authpkg "github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
)

func importExportTest(t *testing.T, handler *mux.Router) {
	option.Testing.DisableAuthorization = false

	const (
		adminUser = "import-export-admin"
		adminPass = "import-export-password"
	)
	if _, _, err := authpkg.AddAdminUser(context.Background(), adminUser, adminPass); err != nil {
		t.Fatalf("add admin user: %v", err)
	}
	defer authpkg.DeleteUser(context.Background(), adminUser)
	adminAuth := basicAuthHeader(adminUser, adminPass)

	t.Run("non-template base", func(t *testing.T) {
		srcBaseID := createBasicNonBoundBase(t)
		defer dropBase(srcBaseID)

		dumpBaseData := exportBase(t, handler, adminAuth, srcBaseID)

		t.Run("without template", func(t *testing.T) {
			importedBaseID := importDumpBase(t, handler, adminAuth, dumpBaseData)
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseHasNoTemplate(t, importedBaseID)
		})

		t.Run("with same-schema template", func(t *testing.T) {
			templateName, templateBaseID := createTemplateFromBasicBase(t)
			defer dropTemplate(templateName, templateBaseID)

			importedBaseID := importDumpBase(t, handler, adminAuth, withTableTemplates(t, dumpBaseData, templateName))
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseUseTemplate(t, importedBaseID, templateName)
			assertTemplateBinding(t, importedBaseID, true)
		})
	})

	t.Run("template-bound base", func(t *testing.T) {
		templateName, templateBaseID := createTemplateFromBasicBase(t)
		defer dropTemplate(templateName, templateBaseID)

		srcBaseID := createBasicTemplateBoundBase(t, templateName)
		defer dropBase(srcBaseID)
		customTableName, customColumnName := addCustomColumnData(t, srcBaseID)

		dumpBaseData := exportBase(t, handler, adminAuth, srcBaseID)

		t.Run("uses exported template by default", func(t *testing.T) {
			importedBaseID := importDumpBase(t, handler, adminAuth, withDefaultTemplate(t, dumpBaseData))
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseUseTemplate(t, importedBaseID, templateName)
			assertTemplateBinding(t, importedBaseID, true)
			assertCustomColumnData(t, importedBaseID, customTableName, customColumnName)
		})

		t.Run("skip template", func(t *testing.T) {
			importedBaseID := importDumpBase(t, handler, adminAuth, withoutTemplate(t, dumpBaseData))
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseHasNoTemplate(t, importedBaseID)
			assertTemplateBinding(t, importedBaseID, false)
		})
	})
}

func addCustomColumnData(t *testing.T, baseID string) (string, string) {
	t.Helper()

	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	tables, err := base.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		if table.IsDeleted || table.TemplateTableID == "" {
			continue
		}
		for _, column := range table.Columns {
			if column.Key == "_pk" {
				continue
			}
			if err := table.UpdateColumn("", column.Name, "", map[string]any{"import_export_custom": true}); err != nil {
				t.Fatal(err)
			}
			return table.Name, column.Name
		}
	}
	t.Fatal("no template-bound column to customize")
	return "", ""
}

func assertCustomColumnData(t *testing.T, baseID, tableName, columnName string) {
	t.Helper()

	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	table, err := base.GetTableByName(tableName, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	column := table.ColumnsByName[columnName]
	if column == nil || !column.DataBool("import_export_custom") {
		t.Fatalf("custom column data was not restored for %s.%s", tableName, columnName)
	}
}

// createTemplateFromBasicBase initializes a template base from the exact basic
// fixture. This gives every source table a same-schema template table.
func createTemplateFromBasicBase(t *testing.T) (string, string) {
	templateName := "import-export-" + uuid.NewString()
	templateBaseID := uuid.Must(uuid.NewUUID()).String()
	base, err := bm.CreateBase(context.Background(), templateBaseID, &fkv.TemplateInfo{
		IsTemplate:      true,
		TemplateName:    templateName,
		TemplateVersion: 1,
	})
	if err != nil {
		t.Fatalf("failed to create template base: %v", err)
	}
	defer base.Close()

	fixtureBase, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		fkv.DropBase(templateBaseID)
		t.Fatal(err)
	}
	defer fixtureBase.Close()

	fixtureTables, err := fixtureBase.GetTables(nil)
	if err != nil {
		fkv.DropBase(templateBaseID)
		t.Fatal(err)
	}

	for _, fixtureTable := range fixtureTables {
		if fixtureTable.IsDeleted {
			continue
		}
		columns := make([]*sqltypes.Column, 0, len(fixtureTable.Columns))
		for _, col := range fixtureTable.Columns {
			if col.Key == "_pk" {
				continue
			}
			if sqltypes.VerifyColumnType(col.Type) {
				columns = append(columns, col)
			}
		}

		tableID, err := base.CreateTableWithColumns(fixtureTable.Name, "", columns)
		if err != nil {
			fkv.DropBase(templateBaseID)
			t.Fatalf("failed to create template table %s: %v", fixtureTable.Name, err)
		}

		table, err := base.GetTableByID(tableID, true, nil)
		if err != nil {
			fkv.DropBase(templateBaseID)
			t.Fatal(err)
		}

		for _, index := range fixtureTable.Indexes {
			if index.IsPrimaryKey() {
				continue
			}
			columnNames := make([]string, 0, len(index.ColumnKeys))
			for _, key := range index.ColumnKeys {
				if column, ok := fixtureTable.ColumnsByKey[key]; ok {
					columnNames = append(columnNames, column.Name)
				}
			}
			if len(columnNames) == 0 {
				continue
			}
			if err := table.CreateIndex(context.Background(), index.Unique, columnNames); err != nil {
				fkv.DropBase(templateBaseID)
				t.Fatalf("failed to create template index on %s: %v", fixtureTable.Name, err)
			}
		}
	}

	version := base.TemplateVersion()
	if _, err := metabase.CreateTemplateMeta(context.Background(), templateBaseID, templateName, version); err != nil {
		fkv.DropBase(templateBaseID)
		t.Fatalf("failed to create template metadata: %v", err)
	}
	return templateName, templateBaseID
}

func createBasicNonBoundBase(t *testing.T) string {
	baseID := uuid.Must(uuid.NewUUID()).String()
	base, err := bm.CreateBase(context.Background(), baseID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	if err := copyBasicTablesIntoBase(baseID); err != nil {
		t.Fatal(err)
	}

	if err := copyBasicRowsIntoBase(baseID); err != nil {
		t.Fatal(err)
	}

	return baseID
}

func createBasicTemplateBoundBase(t *testing.T, templateName string) string {
	info, err := metabase.GetTemplateByName(context.Background(), templateName)
	if err != nil {
		t.Fatal(err)
	}

	baseID := uuid.Must(uuid.NewUUID()).String()
	base, err := bm.CreateBase(context.Background(), baseID, &fkv.TemplateInfo{
		TemplateBaseID:  info.ID,
		TemplateName:    info.Name,
		TemplateVersion: info.Version,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	if err := metabase.BindBaseToTemplate(context.Background(), baseID, info); err != nil {
		fkv.DropBase(baseID)
		t.Fatal(err)
	}

	templateTables, err := base.TemplateBase.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range templateTables {
		if table.IsDeleted {
			continue
		}

		_, err := base.CreateTableFromTemplate(context.Background(), table.Name, table.Name)
		if err != nil {
			t.Fatalf("failed to create template-bound table %s: %v", table.Name, err)
		}
	}

	if err := copyBasicRowsIntoBase(baseID); err != nil {
		t.Fatal(err)
	}
	return baseID
}

// copyBasicTablesIntoBase reuses the fixture through SetBase semantics only
// for its tables.
func copyBasicTablesIntoBase(baseID string) error {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close()

	fixtureBase, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		return err
	}
	defer fixtureBase.Close()

	fixtureTables, err := fixtureBase.GetTables(nil)
	if err != nil {
		return err
	}

	for _, fixtureTable := range fixtureTables {
		if fixtureTable.IsDeleted {
			continue
		}

		columns := make([]*sqltypes.Column, 0, len(fixtureTable.Columns))
		for _, col := range fixtureTable.Columns {
			if col.Key == "_pk" {
				continue
			}
			if sqltypes.VerifyColumnType(col.Type) {
				columns = append(columns, col)
			}
		}

		if _, err := base.CreateTableWithColumns(fixtureTable.Name, "", columns); err != nil {
			return err
		}

	}

	return nil
}

// copyBasicRowsIntoBase reuses the fixture through SetBase semantics only
// for its data values: rows are inserted into already-created template-bound
// tables so their metadata remains owned by the template.
func copyBasicRowsIntoBase(baseID string) error {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close()

	fixtureBase, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		return err
	}
	defer fixtureBase.Close()

	fixtureTables, err := fixtureBase.GetTables(nil)
	if err != nil {
		return err
	}

	for _, fixtureTable := range fixtureTables {
		if fixtureTable.IsDeleted {
			continue
		}
		table, err := base.GetTableByName(fixtureTable.Name, true, nil)
		if err != nil {
			return err
		}

		rows, err := readFixtureRows(fixtureBase, fixtureTable)
		if err != nil {
			return err
		}

		newRows := convertRows(rows, table.ColumnsByName)
		if _, err := table.Insert(context.Background(), newRows, nil); err != nil {
			return err
		}
	}
	return nil
}

func convertRows(rows []sqltypes.Row, columnsByName map[string]*sqltypes.Column) []sqltypes.Row {
	var newRows []sqltypes.Row

	for _, row := range rows {
		newRow := make(sqltypes.Row)
		for k, v := range row {
			col := columnsByName[k]
			if col != nil {
				newRow[col.Key] = v
			}
		}
		newRows = append(newRows, newRow)
	}

	return newRows
}

func readFixtureRows(base *bm.Base, table *bm.Table) ([]sqltypes.Row, error) {
	rtx, err := base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer rtx.Close()

	it := table.ScanKVRows(table.NewKVRowMeta(nil, bm.BuildChunkedColumnIndex(table.Columns)), rtx)
	var rows []sqltypes.Row
	for row := range it.Range() {
		values := make(sqltypes.Row)
		for _, column := range table.Columns {
			if column.Key != "_pk" {
				values[column.Name] = row.Get(column.Key)
			}
		}
		rows = append(rows, values)
	}

	if err := it.Error(); err != nil {
		return nil, err
	}

	return rows, nil
}

func exportBase(t *testing.T, handler http.Handler, authorization, baseID string) string {
	rsp := doRequest(handler, http.MethodGet, fmt.Sprintf("/api/v1/%s/export", baseID), "", authorization, "")
	if rsp.Code != http.StatusOK {
		t.Fatalf("failed to export base: %d %s", rsp.Code, rsp.Body.String())
	}
	if contentType := rsp.Header().Get("Content-Type"); contentType != "application/x-ndjson" {
		t.Fatalf("unexpected export content type %q", contentType)
	}

	return rsp.Body.String()
}

func importDumpBase(t *testing.T, handler http.Handler, authorization, dumpBaseData string) string {
	w := doRequest(handler, http.MethodPost, "/api/v1/import", dumpBaseData, authorization, "application/x-ndjson")
	if w.Code != http.StatusOK {
		t.Fatalf("failed to import base: %d %s", w.Code, w.Body.String())
	}

	var result struct {
		BaseID string `json:"base_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("failed to parse import response: %v", err)
	}

	return result.BaseID
}

func withDefaultTemplate(t *testing.T, dumpBaseData string) string {
	return rewriteDumpMetadata(t, dumpBaseData, func(metadata *dumpMetadata) {
		metadata.ImportTemplateName = metadata.ExportTemplateName
	})
}

func withTableTemplates(t *testing.T, dumpBaseData, templateName string) string {
	return rewriteDumpMetadata(t, dumpBaseData, func(metadata *dumpMetadata) {
		metadata.ImportTemplateName = templateName
		metadata.TableTemplates = make(map[string]any, len(metadata.Tables))
		for _, table := range metadata.Tables {
			metadata.TableTemplates[table.Name] = map[string]any{
				"name": table.Name,
			}
		}
	})
}

func withoutTemplate(t *testing.T, dumpBaseData string) string {
	return rewriteDumpMetadata(t, dumpBaseData, func(metadata *dumpMetadata) {
		metadata.ExportTemplateName = ""
		metadata.ImportTemplateName = ""
		metadata.TableTemplates = nil
		for i := range metadata.Tables {
			metadata.Tables[i].TemplateTableName = ""
		}
	})
}

type dumpMetadata struct {
	ExportTemplateName string         `json:"export_template_name"`
	ImportTemplateName string         `json:"import_template_name"`
	TableTemplates     map[string]any `json:"table_templates,omitempty"`
	Tables             []struct {
		Name              string             `json:"name"`
		TemplateTableName string             `json:"template_table_name,omitempty"`
		Columns           []*sqltypes.Column `json:"columns"`
		CustomColumns     []*sqltypes.Column `json:"custom_columns"`
		Indexes           []struct {
			Columns []string `json:"columns"`
			Unique  bool     `json:"unique"`
		} `json:"indexes"`
	} `json:"tables"`
}

func rewriteDumpMetadata(t *testing.T, dumpBaseData string, rewrite func(*dumpMetadata)) string {
	lines := strings.SplitN(dumpBaseData, "\n", 2)
	if len(lines) != 2 {
		t.Fatalf("invalid dump base data: missing metadata line")
	}

	var transferBaseMeta struct {
		Metadata dumpMetadata `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &transferBaseMeta); err != nil {
		t.Fatalf("failed to parse dump base metadata: %v", err)
	}

	rewrite(&transferBaseMeta.Metadata)
	data, err := json.Marshal(transferBaseMeta)
	if err != nil {
		t.Fatal(err)
	}

	return string(data) + "\n" + lines[1]
}

func assertBaseDataEqual(t *testing.T, wantBaseID, gotBaseID string) {
	want := baseRowCounts(t, wantBaseID)
	got := baseRowCounts(t, gotBaseID)
	if fmt.Sprint(want) != fmt.Sprint(got) {
		t.Fatalf("imported base row counts differ:\nwant: %v\n got: %v", want, got)
	}
}

func baseRowCounts(t *testing.T, baseID string) map[string]int {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	tables, err := base.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int, len(tables))
	for _, table := range tables {
		if table.IsDeleted {
			continue
		}

		rtx, err := base.NewReadTx()
		if err != nil {
			t.Fatal(err)
		}

		it := table.ScanKVRows(table.NewKVRowMeta(nil, bm.BuildChunkedColumnIndex(table.Columns)), rtx)
		for range it.Range() {
			counts[table.Name]++
		}

		rtx.Close()
		if it.Error() != nil {
			t.Fatal(it.Error())
		}
	}
	return counts
}

func assertBaseUseTemplate(t *testing.T, baseID, templateName string) {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if base.TemplateName() != templateName {
		t.Fatalf("base template = %q, want %q", base.TemplateName(), templateName)
	}
}

func assertBaseHasNoTemplate(t *testing.T, baseID string) {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	if base.TemplateName() != "" {
		t.Fatalf("base unexpectedly uses template %q", base.TemplateName())
	}
}

func assertTemplateBinding(t *testing.T, baseID string, wantBound bool) {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	tables, err := base.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		if (table.TemplateTableID != "") != wantBound {
			t.Fatalf("table %s template binding = %q, want bound=%t", table.Name, table.TemplateTableID, wantBound)
		}
	}
}

func dropBase(baseID string) {
	if err := fkv.DropBase(baseID); err != nil {
		panic(err)
	}
	_ = metabase.RemoveBaseTemplateBinding(context.Background(), baseID)
	_ = metabase.RemoveBase(baseID)
}

func dropTemplate(name, baseID string) {
	_ = metabase.Delete(context.Background(), `DELETE FROM templates WHERE name = ?`, name)
	if err := fkv.DropBase(baseID); err != nil {
		panic(err)
	}
}

func doRequest(handler http.Handler, method, path, body, authorization, contentType string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", authorization)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rsp := httptest.NewRecorder()

	handler.ServeHTTP(rsp, req)

	return rsp
}
