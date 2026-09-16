package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/steinfletcher/apitest"

	authpkg "github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/utils"
)

func baseNameTest(t *testing.T, handler *mux.Router) {
	option.Testing.DisableAuthorization = false

	const (
		adminUser = "base-name-admin"
		adminPass = "base-name-admin-password"
		testUser  = "base-name-test"
		testPass  = "base-name-test-password"
	)
	if _, _, err := authpkg.AddAdminUser(context.Background(), adminUser, adminPass); err != nil {
		t.Fatalf("add admin user: %v", err)
	}
	defer authpkg.DeleteUser(context.Background(), adminUser)

	basicAuths[adminUser] = basicAuthHeader(adminUser, adminPass)
	basicAuths[testUser] = basicAuthHeader(testUser, testPass)

	apitest.New().
		Handler(handler).
		Post(baseURL+"/api/v1/users").
		Header("Authorization", basicAuthHeader(adminUser, adminPass)).
		JSON(map[string]any{
			"username": testUser,
			"password": testPass,
		}).
		Expect(t).
		Status(200).
		End()
	basicAuths[testUser] = basicAuthHeader(testUser, testPass)
	defer func() {
		apitest.New().
			Handler(handler).
			Delete(baseURL+"/api/v1/users").
			Header("Authorization", basicAuthHeader(adminUser, adminPass)).
			JSON(map[string]any{
				"username": testUser,
			}).
			Expect(t).
			Status(200).
			End()
	}()

	testBaseName := "my_test_base"

	// Cannot create base with reserved name "template".
	dummyUUID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, dummyUUID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": "template"}).
		Expect(t).
		Status(http.StatusBadRequest).
		End()

	// Cannot create base with a name that is a UUID.
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, dummyUUID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": uuid.New().String()}).
		Expect(t).
		Status(http.StatusBadRequest).
		End()

	testBaseID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, testBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": testBaseName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Cannot create base with same name.
	anotherTestBaseID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, anotherTestBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": testBaseName}).
		Expect(t).
		Status(http.StatusBadRequest).
		End()

	// Test GET metadata using base name
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Test GET base-info using base name
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/base-info", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Test CREATE TABLE using base name
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"table_name": "items"}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Test CREATE COLUMN using base name
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":  "items",
			"column_name": "title",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":  "items",
			"column_name": "price",
			"column_type": "float64",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":  "items",
			"column_name": "code",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Test INSERT ROW and QUERY using base name
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/query", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"sql": "INSERT INTO items (title, price, code) VALUES ('Book', 19.99, 'c1'), ('Pen', 2.50, 'c2')"}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Query with unqualified table name
	var queryResp map[string]any
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/query", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"sql": "SELECT title, price FROM items ORDER BY price ASC"}).
		Expect(t).
		Status(http.StatusOK).
		Assert(func(res *http.Response, req *http.Request) error {
			return json.NewDecoder(res.Body).Decode(&queryResp)
		}).
		End()

	results, ok := queryResp["results"].([]any)
	if !ok || len(results) != 2 {
		t.Fatalf("expected 2 query results, got: %v", queryResp)
	}

	// Test default "template" base APIs
	// Check metadata of template base
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/template/metadata", baseURL)).
		Header("Authorization", basicAuths[adminUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Create a template table under default template base
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/template/tables", baseURL)).
		Header("Authorization", basicAuths[adminUser]).
		JSON(map[string]any{"table_name": "contact_info"}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Add columns to template table
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/template/columns", baseURL)).
		Header("Authorization", basicAuths[adminUser]).
		JSON(map[string]any{
			"table_name":  "contact_info",
			"column_name": "email",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/template/columns", baseURL)).
		Header("Authorization", basicAuths[adminUser]).
		JSON(map[string]any{
			"table_name":  "contact_info",
			"column_name": "phone",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Create table in my_test_base bound to template table in default template base
	// Without template_base_name (should default to "template")
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":          "user_contacts",
			"template_table_name": "contact_info",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Verify the bound table inherits the template columns
	var boundBaseMeta map[string]any
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		Assert(func(res *http.Response, req *http.Request) error {
			return json.NewDecoder(res.Body).Decode(&boundBaseMeta)
		}).
		End()

	tables, _ := boundBaseMeta["tables"].([]any)
	foundBoundTable := false
	for _, tbl := range tables {
		tm := tbl.(map[string]any)
		if tm["name"] == "user_contacts" {
			foundBoundTable = true
			cols := tm["columns"].([]any)
			hasEmail, hasPhone := false, false
			for _, col := range cols {
				cm := col.(map[string]any)
				if cm["name"] == "email" {
					hasEmail = true
				}
				if cm["name"] == "phone" {
					hasPhone = true
				}
			}
			if !hasEmail || !hasPhone {
				t.Fatalf("bound table missing columns from template: %v", cols)
			}
		}
	}
	if !foundBoundTable {
		t.Fatalf("user_contacts bound table not found in metadata: %v", boundBaseMeta)
	}

	// Create base with base name in JSON body
	secondBaseName := "second_named_base"
	secondUUID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, secondUUID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": secondBaseName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Create table in second base
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, secondBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"table_name": "logs"}).
		Expect(t).
		Status(http.StatusOK).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, secondBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":  "logs",
			"column_name": "message",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, secondBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{
			"table_name":  "logs",
			"column_name": "code",
			"column_type": "text",
		}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Insert row in second base
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/query", baseURL, secondBaseName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"sql": "INSERT INTO logs (message, code) VALUES ('init done', 'c1')"}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Update base ID
	newBaseUUID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-id", baseURL, testBaseName)).
		Header("Authorization", basicAuths[adminUser]).
		JSON(map[string]any{"base_id": newBaseUUID}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Metadata via base name should still succeed (resolving to new UUID)
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Delete base by base name
	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Accessing deleted base name returns 404
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusNotFound).
		End()

	testBaseID = uuid.New().String()
	// Re-creating base with the released base name should succeed
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, testBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": testBaseName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Clean up second base
	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, secondBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Clean up recreated test base
	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, testBaseName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Test update-base-name: create unnamed base, add name, update name
	unnamedBaseID := uuid.New().String()
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, unnamedBaseID)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Cannot set reserved name "template"
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, unnamedBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": "template"}).
		Expect(t).
		Status(http.StatusBadRequest).
		End()

	// Cannot set base name that is a UUID
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, unnamedBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": uuid.New().String()}).
		Expect(t).
		Status(http.StatusBadRequest).
		End()

	// Cannot set base name with invalid characters
	for _, invalidName := range []string{"invalid/name", "invalid?name", "invalid:name", "-flag", "..", "."} {
		apitest.New().
			Handler(handler).
			Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, unnamedBaseID)).
			Header("Authorization", basicAuths[testUser]).
			JSON(map[string]any{"name": invalidName}).
			Expect(t).
			Status(http.StatusBadRequest).
			End()
	}

	// Cannot create base with invalid names
	for _, invalidName := range []string{"template", uuid.New().String(), "invalid/name", "invalid?name", "invalid:name", " "} {
		invalidBaseID := uuid.New().String()
		apitest.New().
			Handler(handler).
			Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, invalidBaseID)).
			Header("Authorization", basicAuths[testUser]).
			JSON(map[string]any{"name": invalidName}).
			Expect(t).
			Status(http.StatusBadRequest).
			End()
	}

	// Add base name to unnamed base
	addedName := "added_test_name"
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, unnamedBaseID)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": addedName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Metadata via newly added base name succeeds
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, addedName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Update base name to another name
	updatedName := "updated_test_name"
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, addedName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": updatedName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Old name returns 404
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, addedName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusNotFound).
		End()

	// New name returns 200
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, updatedName)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Update base name to name with space in middle succeeds
	spacedName := "updated test name"
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base/update-base-name", baseURL, updatedName)).
		Header("Authorization", basicAuths[testUser]).
		JSON(map[string]any{"name": spacedName}).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Metadata via base name with space in URL succeeds
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, url.PathEscape(spacedName))).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Clean up unnamed/updated base
	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, url.PathEscape(spacedName))).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusOK).
		End()

	// Query non-existent base returns 404
	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/non_existent_base_random_xyz/metadata", baseURL)).
		Header("Authorization", basicAuths[testUser]).
		Expect(t).
		Status(http.StatusNotFound).
		End()

	// Check metabase direct queries to ensure clean cache
	_, err := metabase.GetBaseIDByName(context.Background(), testBaseName)
	if err == nil {
		t.Fatalf("expected base name %s to be removed from metabase/cache", testBaseName)
	}
	_ = utils.DefaultTemplateBaseUUID
}
