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

// importExportTest exercises the APIs against real base metadata and rows. The
// source data is initialized from basic.bm.json, just as initBMBase initializes
// the regular basic test base.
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
		sourceBaseID := initializeBasicBase(t)
		defer dropBase(sourceBaseID)

		dump := exportBase(t, handler, adminAuth, sourceBaseID)

		t.Run("without template", func(t *testing.T) {
			importedBaseID := importDump(t, handler, adminAuth, dump)
			defer dropBase(importedBaseID)
			assertBaseDataEqual(t, sourceBaseID, importedBaseID)
			assertBaseHasNoTemplate(t, importedBaseID)
		})

		t.Run("with same-schema template", func(t *testing.T) {
			templateName, templateBaseID := createTemplateFromBasicBase(t)
			defer dropTemplate(templateName, templateBaseID)

			importedBaseID := importDump(t, handler, adminAuth, withTemplateMapping(t, dump, templateName))
			defer dropBase(importedBaseID)
			assertBaseDataEqual(t, sourceBaseID, importedBaseID)
			assertBaseUsesTemplate(t, importedBaseID, templateName)
			assertAllTablesAreTemplateBound(t, importedBaseID)
		})
	})

	t.Run("template-bound base", func(t *testing.T) {
		templateName, templateBaseID := createTemplateFromBasicBase(t)
		defer dropTemplate(templateName, templateBaseID)

		sourceBaseID := createBasicTemplateBoundBase(t, templateName)
		defer dropBase(sourceBaseID)
		dump := exportBase(t, handler, adminAuth, sourceBaseID)

		t.Run("uses exported template by default", func(t *testing.T) {
			importedBaseID := importDump(t, handler, adminAuth, dump)
			defer dropBase(importedBaseID)
			assertBaseDataEqual(t, sourceBaseID, importedBaseID)
			assertBaseUsesTemplate(t, importedBaseID, templateName)
			assertAllTablesAreTemplateBound(t, importedBaseID)
		})

		t.Run("skip template", func(t *testing.T) {
			importedBaseID := importDump(t, handler, adminAuth, withoutTemplate(t, dump))
			defer dropBase(importedBaseID)
			assertBaseDataEqual(t, sourceBaseID, importedBaseID)
			assertBaseHasNoTemplate(t, importedBaseID)
			assertNoTablesAreTemplateBound(t, importedBaseID)
		})
	})
}

func initializeBasicBase(t *testing.T) string {
	t.Helper()

	data, err := os.ReadFile("testdata/basic.bm.json")
	if err != nil {
		t.Fatal(err)
	}
	baseID := uuid.Must(uuid.NewUUID()).String()
	if err := bm.SetBase(baseID, data); err != nil {
		t.Fatalf("initialize basic base: %v", err)
	}
	return baseID
}

// createTemplateFromBasicBase initializes a template base from the exact basic
// fixture. This gives every source table a same-schema template table.
func createTemplateFromBasicBase(t *testing.T) (string, string) {
	t.Helper()

	templateName := "import-export-" + uuid.NewString()
	templateBaseID := uuid.Must(uuid.NewUUID()).String()
	base, err := bm.CreateBase(context.Background(), templateBaseID, &fkv.TemplateInfo{
		IsTemplate:      true,
		TemplateName:    templateName,
		TemplateVersion: 1,
	})
	if err != nil {
		t.Fatalf("create template base: %v", err)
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
		for _, column := range fixtureTable.Columns {
			if column.Key == "_pk" {
				continue
			}
			columns = append(columns, column.Copy())
		}
		tableID, err := base.CreateTableWithColumns(fixtureTable.Name, "", columns)
		if err != nil {
			fkv.DropBase(templateBaseID)
			t.Fatalf("create template table %s: %v", fixtureTable.Name, err)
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
				t.Fatalf("create template index on %s: %v", fixtureTable.Name, err)
			}
		}
	}
	version := base.TemplateVersion()
	if _, err := metabase.CreateTemplateMeta(context.Background(), templateBaseID, templateName, version); err != nil {
		fkv.DropBase(templateBaseID)
		t.Fatalf("create template metadata: %v", err)
	}
	return templateName, templateBaseID
}

func createBasicTemplateBoundBase(t *testing.T, templateName string) string {
	t.Helper()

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
		if _, err := base.CreateTableFromTemplate(table.Name, table.Name); err != nil {
			t.Fatalf("create template-bound table %s: %v", table.Name, err)
		}
	}

	// Populate the bound base with the actual basic fixture rows while retaining
	// the template-owned table definitions.
	if err := copyBasicRowsIntoBoundBase(baseID); err != nil {
		t.Fatal(err)
	}
	return baseID
}

// copyBasicRowsIntoBoundBase reuses the fixture through SetBase semantics only
// for its data values: rows are inserted into already-created template-bound
// tables so their metadata remains owned by the template.
func copyBasicRowsIntoBoundBase(baseID string) error {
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
		if _, err := table.Insert(context.Background(), rows, nil); err != nil {
			return err
		}
	}
	return nil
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
				values[column.Key] = row.Get(column.Key)
			}
		}
		rows = append(rows, values)
	}
	return rows, it.Error()
}

func exportBase(t *testing.T, handler http.Handler, authorization, baseID string) string {
	t.Helper()
	w := doAPIRequest(handler, http.MethodGet, fmt.Sprintf("/api/v1/%s/export", baseID), "", authorization, "")
	if w.Code != http.StatusOK {
		t.Fatalf("export: %d %s", w.Code, w.Body.String())
	}
	if contentType := w.Header().Get("Content-Type"); contentType != "application/x-ndjson" {
		t.Fatalf("unexpected export content type %q", contentType)
	}
	return w.Body.String()
}

func importDump(t *testing.T, handler http.Handler, authorization, dump string) string {
	t.Helper()
	w := doAPIRequest(handler, http.MethodPost, "/api/v1/import", dump, authorization, "application/x-ndjson")
	if w.Code != http.StatusOK {
		t.Fatalf("import: %d %s", w.Code, w.Body.String())
	}
	var result struct {
		BaseID string `json:"base_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("parse import response: %v", err)
	}
	return result.BaseID
}

func withTemplateMapping(t *testing.T, dump, templateName string) string {
	t.Helper()
	return rewriteDumpMetadata(t, dump, func(metadata *dumpMetadata) {
		metadata.ImportTemplateName = templateName
		metadata.TableTemplates = make(map[string]string, len(metadata.Tables))
		for _, table := range metadata.Tables {
			metadata.TableTemplates[table.Name] = table.Name
		}
	})
}

func withoutTemplate(t *testing.T, dump string) string {
	t.Helper()
	return rewriteDumpMetadata(t, dump, func(metadata *dumpMetadata) {
		metadata.ExportTemplateName = ""
		metadata.ImportTemplateName = ""
		metadata.TableTemplates = nil
		for i := range metadata.Tables {
			metadata.Tables[i].TemplateTableName = ""
		}
	})
}

type dumpMetadata struct {
	ExportTemplateName string            `json:"export_template_name"`
	ImportTemplateName string            `json:"import_template_name"`
	TableTemplates     map[string]string `json:"table_templates,omitempty"`
	Tables             []struct {
		Name              string `json:"name"`
		TemplateTableName string `json:"template_table_name,omitempty"`
	} `json:"tables"`
}

func rewriteDumpMetadata(t *testing.T, dump string, update func(*dumpMetadata)) string {
	t.Helper()
	lines := strings.SplitN(dump, "\n", 2)
	if len(lines) != 2 {
		t.Fatalf("invalid dump: missing metadata line")
	}
	var envelope struct {
		Metadata dumpMetadata `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &envelope); err != nil {
		t.Fatalf("parse dump metadata: %v", err)
	}
	update(&envelope.Metadata)
	data, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return string(data) + "\n" + lines[1]
}

func assertBaseDataEqual(t *testing.T, wantBaseID, gotBaseID string) {
	t.Helper()
	want := baseRowCounts(t, wantBaseID)
	got := baseRowCounts(t, gotBaseID)
	if fmt.Sprint(want) != fmt.Sprint(got) {
		t.Fatalf("imported base row counts differ:\nwant: %v\n got: %v", want, got)
	}
}

func baseRowCounts(t *testing.T, baseID string) map[string]int {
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

func assertBaseUsesTemplate(t *testing.T, baseID, templateName string) {
	t.Helper()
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
	t.Helper()
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	if base.TemplateName() != "" {
		t.Fatalf("base unexpectedly uses template %q", base.TemplateName())
	}
}

func assertAllTablesAreTemplateBound(t *testing.T, baseID string) {
	t.Helper()
	assertTemplateBinding(t, baseID, true)
}

func assertNoTablesAreTemplateBound(t *testing.T, baseID string) {
	t.Helper()
	assertTemplateBinding(t, baseID, false)
}

func assertTemplateBinding(t *testing.T, baseID string, wantBound bool) {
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

func doAPIRequest(handler http.Handler, method, path, body, authorization, contentType string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", authorization)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	return resp
}
