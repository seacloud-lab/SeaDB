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

	"github.com/seafileltd/sea-db/cmd/common"
	authpkg "github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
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
	t.Run("rejects duplicate imported identifiers", func(t *testing.T) {
		for _, tables := range []string{
			`[{"id":"same","name":"First","columns":[]},{"id":"same","name":"Second","columns":[]}]`,
			`[{"id":"same","name":"First","columns":[{"key":"same","name":"A","type":"text"},{"key":"same","name":"B","type":"text"}]}]`,
		} {
			response := doRequest(handler, http.MethodPost, "/api/v1/import", `{"metadata":{"tables":`+tables+"}}\n{\"done\":true}\n", adminAuth, "application/x-ndjson")
			if response.Code == http.StatusOK {
				t.Fatal("duplicate identifiers must not overwrite imported metadata")
			}
		}
	})

	t.Run("preserves identifiers and auto-links", func(t *testing.T) {
		// Includes a forward reference, reverse reference, and a self-link.
		dump := `{"metadata":{"tables":[{"id":"src1","name":"Source","columns":[{"key":"name","name":"Name","type":"text"},{"key":"self","name":"Self","type":"auto-link","data":{"other_table_id":"src1","table1_key":"name","table2_key":"name","display_column_key":"name"}},{"key":"link","name":"Links","type":"auto-link","data":{"other_table_id":"dst1","table1_key":"name","table2_key":"name","display_column_key":"name"}}]},{"id":"dst1","name":"Target","columns":[{"key":"name","name":"Name","type":"text"},{"key":"back","name":"Back","type":"auto-link","data":{"other_table_id":"src1","table1_key":"name","table2_key":"name","display_column_key":"name"}}]}]}}
{"table":"Source"}
{"row":{"_pk":7,"Name":"same","Self":[],"Links":[]}}
{"table":"Target"}
{"row":{"_pk":9,"Name":"same","Back":[]}}
{"done":true}
`
		baseID := importDumpBase(t, handler, adminAuth, dump)
		defer dropBase(baseID)
		// Exercise actual export -> import as well as the hand-authored fixture.
		roundTripID := importDumpBase(t, handler, adminAuth, exportBase(t, handler, adminAuth, baseID))
		defer dropBase(roundTripID)
		for _, id := range []string{baseID, roundTripID} {
			base, err := bm.GetBase(id, false)
			if err != nil {
				t.Fatal(err)
			}
			func() {
				defer base.Close()
				source, err := base.GetTableByID("src1", false, nil)
				if err != nil {
					t.Fatal(err)
				}
				for key, name := range map[string]string{"name": "Name", "self": "Self", "link": "Links"} {
					if source.ColumnsByKey[key] == nil || source.ColumnsByKey[key].Name != name {
						t.Fatalf("lost column key %s", key)
					}
				}
				bases := optimizer.NewBases()
				bases.KV[id] = base
				node, err := parser.Parse("SELECT Self, Links FROM Source")
				if err != nil {
					t.Fatal(err)
				}
				_, plan, err := optimizer.OptimizeSelectStmt(context.Background(), node.(*ast.SelectStmt), nil, bases, optimizer.Flags{ConvertKeys: true}, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer optimizer.ReleaseHashJoinMemory(plan.MemSize)
				data, err := execute.Execute(plan)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(data), `"_pk":7`) || !strings.Contains(string(data), `"_pk":9`) {
					t.Fatalf("links did not survive import: %s", data)
				}
				target, err := base.GetTableByID("dst1", false, nil)
				if err != nil {
					t.Fatal(err)
				}
				if target.ColumnsByKey["back"].DataString("other_table_id") != "src1" {
					t.Fatal("reverse reference changed")
				}
			}()
		}
	})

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
			templateBaseName, templateBaseID := createTemplateFromBasicBase(t, adminUser)
			defer dropTemplate(templateBaseName, templateBaseID)

			importedBaseID := importDumpBase(t, handler, adminAuth, withTableTemplates(t, dumpBaseData))
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseUseTemplate(t, importedBaseID, templateBaseName)
			assertTemplateBinding(t, importedBaseID, true)
		})
	})

	t.Run("template-bound base", func(t *testing.T) {
		templateBaseName, templateBaseID := createTemplateFromBasicBase(t, adminUser)
		defer dropTemplate(templateBaseName, templateBaseID)

		srcBaseID := createBasicTemplateBoundBase(t, templateBaseName)
		defer dropBase(srcBaseID)
		customTableName, customColumnName := addCustomColumnData(t, srcBaseID)

		dumpBaseData := exportBase(t, handler, adminAuth, srcBaseID)

		t.Run("uses exported template by default", func(t *testing.T) {
			importedBaseID := importDumpBase(t, handler, adminAuth, withDefaultTemplate(t, dumpBaseData))
			defer dropBase(importedBaseID)

			assertBaseDataEqual(t, srcBaseID, importedBaseID)
			assertBaseUseTemplate(t, importedBaseID, templateBaseName)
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

// createTemplateFromBasicBase copies the portable columns of the basic fixture.
// Auto-links reference table IDs belonging to the fixture base and are omitted
// just as they are when constructing the non-template export source below.
func createTemplateFromBasicBase(t *testing.T, username string) (string, string) {
	tplInfo, err := metabase.GetDefaultTemplateByUser(context.Background(), username)
	if err != nil {
		t.Fatalf("failed to get default template for %s: %v", username, err)
	}
	templateBaseName := tplInfo.Name
	templateBaseID := tplInfo.ID

	base, err := bm.GetBase(templateBaseID, false)
	if err != nil {
		t.Fatalf("failed to get template base: %v", err)
	}
	defer base.Close()

	fixtureBase, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		t.Fatal(err)
	}
	defer fixtureBase.Close()

	fixtureTables, err := fixtureBase.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}

	for _, fixtureTable := range fixtureTables {
		if fixtureTable.IsDeleted {
			continue
		}
		if t, _ := base.GetTableByName(fixtureTable.Name, false, nil); t != nil {
			continue
		}
		columns := make([]*sqltypes.Column, 0, len(fixtureTable.Columns))
		for _, col := range fixtureTable.Columns {
			if col.Key == "_pk" || sqltypes.IsVirtual(col.Type) {
				continue
			}
			if sqltypes.VerifyColumnType(col.Type) {
				columns = append(columns, col.Copy())
			}
		}

		tableID, err := base.CreateTableWithColumns(fixtureTable.Name, nil, columns)
		if err != nil {
			t.Fatalf("failed to create template table %s: %v", fixtureTable.Name, err)
		}

		table, err := base.GetTableByID(tableID, true, nil)
		if err != nil {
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
				t.Fatalf("failed to create template index on %s: %v", fixtureTable.Name, err)
			}
		}
	}

	return templateBaseName, templateBaseID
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

func createBasicTemplateBoundBase(t *testing.T, templateBaseName string) string {
	info, err := metabase.GetTemplateByName(context.Background(), templateBaseName)
	if err != nil {
		t.Fatal(err)
	}

	baseID := uuid.Must(uuid.NewUUID()).String()
	base, err := bm.CreateBase(context.Background(), baseID, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	tplBase, err := bm.GetBase(info.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer tplBase.Close()

	templateTables, err := tplBase.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range templateTables {
		if table.IsDeleted {
			continue
		}

		tableID, err := base.CreateTableFromTemplate(context.Background(), table.Name, info.ID, table.Name)
		if err != nil {
			t.Fatalf("failed to create template-bound table %s: %v", table.Name, err)
		}
		newTable, err := base.GetTableByID(tableID, true, nil)
		if err != nil {
			t.Fatalf("failed to get table %s: %v", table.Name, err)
		}
		if err := metabase.BindTableToTemplate(context.Background(), baseID, tableID, info.ID, newTable.TemplateTableID); err != nil {
			t.Fatalf("failed to bind table %s to template: %v", table.Name, err)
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
			if col.Key == "_pk" || sqltypes.IsVirtual(col.Type) {
				continue
			}
			if sqltypes.VerifyColumnType(col.Type) {
				columns = append(columns, col.Copy())
			}
		}

		if _, err := base.CreateTableWithColumns(fixtureTable.Name, nil, columns); err != nil {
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
	return dumpBaseData
}

func withTableTemplates(t *testing.T, dumpBaseData string) string {
	return rewriteDumpMetadata(t, dumpBaseData, func(metadata *common.BaseMetadata) {
		for _, table := range metadata.Tables {
			table.TemplateTableName = table.Name
		}
	})
}

func withoutTemplate(t *testing.T, dumpBaseData string) string {
	return rewriteDumpMetadata(t, dumpBaseData, func(metadata *common.BaseMetadata) {
		for i := range metadata.Tables {
			metadata.Tables[i].TemplateTableName = ""
		}
	})
}

func rewriteDumpMetadata(t *testing.T, dumpBaseData string, rewrite func(*common.BaseMetadata)) string {
	lines := strings.SplitN(dumpBaseData, "\n", 2)
	if len(lines) != 2 {
		t.Fatalf("invalid dump base data: missing metadata line")
	}

	var transferBaseMeta common.TransferMeta
	if err := json.Unmarshal([]byte(lines[0]), &transferBaseMeta); err != nil {
		t.Fatalf("failed to parse dump base metadata: %v", err)
	}

	rewrite(transferBaseMeta.Meta)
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

func assertBaseUseTemplate(t *testing.T, baseID, templateBaseName string) {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	tables, err := base.GetTables(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) == 0 {
		t.Fatalf("base %s has no tables", baseID)
	}
	for _, table := range tables {
		if table.IsDeleted {
			continue
		}
		if !table.IsBoundTable() {
			t.Fatalf("table %s in base %s is not bound to template", table.Name, baseID)
		}
	}
}

func assertBaseHasNoTemplate(t *testing.T, baseID string) {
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
		if table.IsBoundTable() {
			t.Fatalf("table %s in base %s unexpectedly bound to template", table.Name, baseID)
		}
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
		if table.IsBoundTable() != wantBound {
			t.Fatalf("table %s template binding = %t, want bound=%t", table.Name, table.IsBoundTable(), wantBound)
		}
	}
}

func dropBase(baseID string) {
	if err := kv.Drop(baseID); err != nil {
		panic(err)
	}
	_ = metabase.RemoveBaseTemplateBindings(context.Background(), baseID)
	_ = metabase.RemoveBase(baseID)
}

func dropTemplate(name, baseID string) {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		return
	}
	defer base.Close()
	tables, err := base.GetTables(nil)
	if err != nil {
		return
	}
	for _, t := range tables {
		_ = base.DeleteTable(t.Id, t.Name)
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
