package test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/steinfletcher/apitest"

	authpkg "github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

var (
	apiTestUUID string
	baseURL     string
	basicAuths  = map[string]string{
		adminUser: basicAuthHeader(adminUser, adminPass),
		testUser:  basicAuthHeader(testUser, testPass),
	}
	apiKeyByUser = make(map[string]*apiKeyInfo)
)

const (
	adminUser = "admin"
	adminPass = "admin_password"

	testUser = "test"
	oldPass  = "old_password"
	testPass = "test_password"
)

func initMock() error {
	apiTestUUID = testdata["api-test"]

	return nil
}

func createTokenStr() string {
	tokenStr := basicAuthHeader(adminUser, adminPass)
	return tokenStr
}

func createJWTTokenStr(baseID string, tables, permissions []string) (string, error) {
	username := "test@auth.local"
	tokenStr, err := utils.GenJWTToken(baseID, username, option.Auth.PrivateKey, tables, permissions)
	if err != nil {
		return "", err
	}
	tokenStr = "Bearer " + tokenStr
	return tokenStr, nil
}

func TestAPI(t *testing.T) {
	option.Testing.DisableAuthorization = true
	originAccessWriter := service.AccessLog.Writer()
	service.AccessLog.SetOutput(os.Stdout)
	defer func() {
		service.AccessLog.SetOutput(originAccessWriter)
	}()
	originSlowWriter := service.SlowLog.Writer()
	service.SlowLog.SetOutput(os.Stdout)
	defer func() {
		service.SlowLog.SetOutput(originSlowWriter)
	}()

	handler := service.NewHTTPRouter()

	if err := insertAndDeleteRowsTest(t, handler); err != nil {
		t.Errorf("insetAndDeleteRows test error: %v", err)
	}
	if err := replaceRowsTest(t, handler); err != nil {
		t.Errorf("replaceRows test error: %v", err)
	}
	if err := updateRowsPOSTTest(t, handler); err != nil {
		t.Errorf("updateRows test error: %v", err)
	}

	if err := queryTest(t, handler); err != nil {
		t.Errorf("query test error: %v", err)
	}

	userManagerTest(t, handler)
}

func updateRowsPOSTTest(t *testing.T, handler *mux.Router) error {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/` + apiTestUUID + `/rows/`

	testCases := []service.TestUpdateRowsBody{
		{
			TableName: "Table2",
			Updates: []service.UpdatedRow{
				{
					PrimaryKey: 1,
					Row: sqltypes.Row{
						"名称": "T2R1_updated",
					},
				},
				{
					PrimaryKey: 2,
					Row: sqltypes.Row{
						"名称": "T2R3_updated",
					},
				},
			},
		},
		{
			TableName: "Table1",
			Updates: []service.UpdatedRow{
				{
					PrimaryKey: 3,
					Row: sqltypes.Row{
						"名称":         "T1R1_updated",
						"multi_col":  []string{"tag3", "tag4"},
						"single_col": "stag4",
					},
				},
				{
					PrimaryKey: 4,
					Row: sqltypes.Row{
						"名称":         "T1R3_updated",
						"multi_col":  []string{"tag1", "tag2"},
						"single_col": "stag1",
						"image_col": []string{
							"https://gimg2.baidu.com/image_search/src=http%3A%2F%2Fpic1.zhimg.com%2F80%2Fv2-bf76643f649fac0b8af29bf014ddab22_720w.jpg%3Fsource%3D1940ef5c&refer=http%3A%2F%2Fpic1.zhimg.com&app=2002&size=f9999,10000&q=a80&n=0&g=0n&fmt=auto?sec=1670140300&t=02e27b70afb51d3ee13bb205534bb432",
						},
						"file_col": []map[string]interface{}{
							{"name": "\u8303\u6d77\u8363 - \u5bb6\u4e61.mp3",
								"size": 8527162,
								"type": "file",
								"url":  "http://127.0.0.1/workspace/1/asset/16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e/files/2022-11/%E8%8C%83%E6%B5%B7%E8%8D%A3%20-%20%E5%AE%B6%E4%B9%A1.mp3",
							},
						},
					},
				},
			},
		},
		{
			TableName: "Table1",
			Updates: []service.UpdatedRow{
				{
					PrimaryKey: 3,
					Row: sqltypes.Row{
						"_last_modifier": "test@local.user",
					},
				},
				{
					PrimaryKey: 4,
					Row: sqltypes.Row{
						"_last_modifier": "default@local.user",
						"_mtime":         "2020-08-09T09:21:45.998+00:00",
					},
				},
			},
		},
	}

	tables := []string{"Table1", "Table2"}
	permissions := []string{"all"}
	tokenStr, err := createJWTTokenStr(apiTestUUID, tables, permissions)
	if err != nil {
		return err
	}
	for i, c := range testCases {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test case[%d] error: %w", i, err)
		}
		apitest.New("insertRowsCB-POST-test").
			Handler(handler).
			Put(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(`{"success":true}`).
			Status(http.StatusOK).
			End()
	}
	return nil
}

func insertAndDeleteRowsTest(t *testing.T, handler *mux.Router) error {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/` + apiTestUUID + `/rows/`

	testInsertCases := []service.TestInsertRowsBody{
		{
			TableName: "Table1",
			Rows: []sqltypes.Row{
				{
					"_id":     "fm6cKOawQt2Af-bE38m201",
					"名称":      "InsertR1_withID",
					"num_col": 99,
					"longText_col": map[string]string{
						"text":    "long text 2\n\n\n",
						"preview": "long text 2   ",
					},
					"collaborator_col": []string{"25047b1824724d689e201dd820640d2b@auth.local"},
					"date_col":         "2019-11-05T00:00:00+08:00",
				},
				{
					"_id":        "fm6cKOawQt2Af-bE38m202",
					"名称":         "InsertR2_withID",
					"single_col": "stag2",
					"multi_col":  []string{"tag3", "tag2"},
					"image_col": []string{
						"https://gimg2.baidu.com/image_search/src=http%3A%2F%2F5b0988e595225.cdn.sohucs.com%2Fq_70%2Cc_zoom%2Cw_640%2Fimages%2F20180417%2Fe2aa8596e8bd4bc388e0c0141f3c39af.jpeg&refer=http%3A%2F%2F5b0988e595225.cdn.sohucs.com&app=2002&size=f9999,10000&q=a80&n=0&g=0n&fmt=auto?sec=1670140204&t=9e4c91b5cf1f8bc3c698ba736f903e1a",
						"https://gimg2.baidu.com/image_search/src=http%3A%2F%2Fimg.alicdn.com%2Fbao%2Fuploaded%2Fi3%2F820683555%2FO1CN01Ij4ilE1c8EjqcJVzl_%21%21820683555.jpg&refer=http%3A%2F%2Fimg.alicdn.com&app=2002&size=f9999,10000&q=a80&n=0&g=0n&fmt=auto?sec=1670140174&t=909cb734030cffc1744d6ba89fba1aae",
					},
					"file_col": []interface{}{
						map[string]interface{}{
							"name": "WechatIMG64695.png",
							"size": 1144474,
							"type": "file",
							"url":  "http://127.0.0.1/workspace/1/asset/16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e/files/2022-11/WechatIMG64695.png",
						},
						map[string]interface{}{
							"name": "pprof.fileserver.samples.cpu.060.pb.gz",
							"size": 33235,
							"type": "file",
							"url":  "http://127.0.0.1/workspace/1/asset/16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e/files/2022-11/pprof.fileserver.samples.cpu.060.pb.gz",
						},
					},
				},
			},
		},
		{
			TableName: "Table1",
			Rows: []sqltypes.Row{
				{
					"名称":            "InsertR3",
					"_id":           "fm6cKOawQt2Af-bE38m203",
					"check-box_col": true,
					"rate_col":      2,
					"duration_col":  3599,
				},
				{
					"名称":            "InsertR4",
					"_id":           "fm6cKOawQt2Af-bE38m204",
					"check-box_col": false,
					"url_col":       "www.google.com",
				},
			},
		},
	}

	testDeleteCases := []service.TestDeleteRowsBody{
		{
			TableName: "Table1",
			RowPKs: []uint64{
				1,
				2,
			},
		},
		{
			TableName: "Table3",
			RowPKs: []uint64{
				1,
				2,
			},
		},
	}

	tables := []string{"Table1", "Table3"}
	permissions := []string{"all"}
	tokenStr, err := createJWTTokenStr(apiTestUUID, tables, permissions)
	if err != nil {
		return err
	}

	wantPKs := []string{
		"[4,5]",
		"[6,7]",
	}
	for i, c := range testInsertCases {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test insert case[%d] error: %w", i, err)
		}
		wantBody := fmt.Sprintf(`{"error_message":"", "inserted_row_count":%d, "pks":%s}`, len(c.Rows), wantPKs[i])
		apitest.New("insertRowsCB-POST-test").
			Handler(handler).
			Post(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(wantBody).
			Status(http.StatusOK).
			End()
		for _, r := range c.Rows {
			sql := fmt.Sprintf("SELECT * From %s WHERE 名称 = '%s'", c.TableName, r["名称"])
			rows, _, err := execOnBase("api-test", sql, nil, optimizer.Flags{})
			if err != nil {
				return err
			}
			if len(rows) != 1 {
				return fmt.Errorf("case %d insert failed", i)
			}
		}
	}

	url = fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/` + apiTestUUID + `/rows/`
	for i, c := range testDeleteCases {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test delete case[%d] error: %w", i, err)
		}
		wantBody := fmt.Sprintf(`{"deleted_rows":%d}`, len(c.RowPKs))
		apitest.New("deleteRowsCB-POST-test").
			Handler(handler).
			Delete(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(wantBody).
			Status(http.StatusOK).
			End()
	}
	return nil
}

func replaceRowsTest(t *testing.T, handler *mux.Router) error {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/` + apiTestUUID + `/rows/`

	testReplaceCases := []service.TestInsertRowsBody{
		{
			Replace:   true,
			TableName: "Table1",
			Rows: []sqltypes.Row{
				{
					"_id":     "fm6cKOawQt2Af-bE38m201",
					"名称":      "ReplaceR1",
					"num_col": 99,
					"longText_col": map[string]string{
						"text":    "long text 2\n\n\n",
						"preview": "long text 2   ",
					},
					"collaborator_col": []string{"25047b1824724d689e201dd820640d2b@auth.local"},
					"date_col":         "2019-11-05T00:00:00+08:00",
				},
				{
					"_id":        "fm6cKOawQt2Af-bE38m202",
					"名称":         "ReplaceR2",
					"single_col": "stag2",
					"multi_col":  []string{"tag3", "tag2"},
					"image_col": []string{
						"https://gimg2.baidu.com/image_search/src=http%3A%2F%2F5b0988e595225.cdn.sohucs.com%2Fq_70%2Cc_zoom%2Cw_640%2Fimages%2F20180417%2Fe2aa8596e8bd4bc388e0c0141f3c39af.jpeg&refer=http%3A%2F%2F5b0988e595225.cdn.sohucs.com&app=2002&size=f9999,10000&q=a80&n=0&g=0n&fmt=auto?sec=1670140204&t=9e4c91b5cf1f8bc3c698ba736f903e1a",
						"https://gimg2.baidu.com/image_search/src=http%3A%2F%2Fimg.alicdn.com%2Fbao%2Fuploaded%2Fi3%2F820683555%2FO1CN01Ij4ilE1c8EjqcJVzl_%21%21820683555.jpg&refer=http%3A%2F%2Fimg.alicdn.com&app=2002&size=f9999,10000&q=a80&n=0&g=0n&fmt=auto?sec=1670140174&t=909cb734030cffc1744d6ba89fba1aae",
					},
					"file_col": []interface{}{
						map[string]interface{}{
							"name": "WechatIMG64695.png",
							"size": 1144474,
							"type": "file",
							"url":  "http://127.0.0.1/workspace/1/asset/16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e/files/2022-11/WechatIMG64695.png",
						},
						map[string]interface{}{
							"name": "pprof.fileserver.samples.cpu.060.pb.gz",
							"size": 33235,
							"type": "file",
							"url":  "http://127.0.0.1/workspace/1/asset/16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e/files/2022-11/pprof.fileserver.samples.cpu.060.pb.gz",
						},
					},
				},
			},
		},
		{
			Replace:   true,
			TableName: "Table1",
			Rows: []sqltypes.Row{
				{
					"_id":           "fm6cKOawQt2Af-bE38m201",
					"名称":            "ReplaceR3",
					"check-box_col": true,
					"rate_col":      2,
					"duration_col":  3599,
				},
				{
					"名称":            "ReplaceR4",
					"check-box_col": false,
					"url_col":       "www.google.com",
				},
			},
		},
	}

	tables := []string{"Table1"}
	permissions := []string{"all"}
	tokenStr, err := createJWTTokenStr(apiTestUUID, tables, permissions)
	if err != nil {
		return err
	}

	wantPKs := []string{
		"[8,9]",
		"[10,11]",
	}
	for i, c := range testReplaceCases {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test insert case[%d] error: %w", i, err)
		}
		wantBody := fmt.Sprintf(`{"error_message":"", "inserted_row_count":%d, "pks":%s}`, len(c.Rows), wantPKs[i])
		apitest.New("insertRowsCB-POST-test").
			Handler(handler).
			Post(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(wantBody).
			Status(http.StatusOK).
			End()
		for _, r := range c.Rows {
			sql := fmt.Sprintf("SELECT * From %s WHERE 名称 = '%s'", c.TableName, r["名称"])
			rows, _, err := execOnBase("api-test", sql, nil, optimizer.Flags{})
			if err != nil {
				return err
			}
			if len(rows) != 1 {
				return fmt.Errorf("case %d insert failed", i)
			}
		}
	}

	return nil
}

func queryTest(t *testing.T, handler *mux.Router) error {
	base, err := basemanager.GetBase(apiTestUUID, false)
	if err != nil {
		return err
	}
	defer base.Close()
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/` + apiTestUUID + `/query/`

	testQueryWriteCase := []service.TestQueryBody{
		{
			Sql: "INSERT INTO Table1(名称,_id) VALUES ('其他1','fm6cKOawQt2Af-bE38m205')",
		},
		{
			Sql: "REPLACE INTO Table1(名称) VALUES ('其他2')",
		},
		{
			Sql: "UPDATE `Table1` SET `名称`='其他1' WHERE `名称`='12'",
		},
		{
			Sql: "DELETE FROM `Table1` WHERE `名称`='12'",
		},
		{
			Sql: "INSERT INTO Table1(名称,_id) VALUES ('12','fm6cKOawQt2Af-bE38m206')",
		},
	}
	testQueryReadCase := []service.TestQueryBody{

		{
			Sql: "SELECT `名称` FROM Table1 WHERE `名称`='12'",
		},
	}

	tables := []string{"Table1"}
	permissions := []string{"all"}
	tokenStr, err := createJWTTokenStr(apiTestUUID, tables, permissions)
	if err != nil {
		return err
	}

	for i, c := range testQueryWriteCase {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test query update case[%d] error: %w", i, err)
		}
		wantBody := `{"error_message":"","success":true,"metadata":null,"results":null,"is_join_stmt":false}`
		apitest.New("query-write-test").
			Handler(handler).
			Post(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(wantBody).
			Status(http.StatusOK).
			End()

	}

	for i, c := range testQueryReadCase {
		requestBody, err := sonic.Marshal(c)
		if err != nil {
			return fmt.Errorf("test query select case[%d] error: %w", i, err)
		}
		wantBody := fmt.Sprintf(`{
    "error_message": "",
    "success": true,
    "metadata": [
        {
            "id": "0000",
            "key": "0000",
            "name": "名称",
            "type": "text",
            "data": null,
            "table_id": "%s",
            "table_name": "Table1",
            "base_id": "16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e"
        }
    ],
    "results": [
        {
            "0000": "12"
        }
    ],
	"is_join_stmt": false
}`, table.Id)

		apitest.New("query-read-test").
			Handler(handler).
			Post(url).
			Body(string(requestBody)).
			Header("Authorization", tokenStr).
			Expect(t).
			Body(wantBody).
			Status(http.StatusOK).
			End()

	}

	return nil
}

type apiKeyInfo struct {
	keyID   string
	encoded string
}

func basicAuthHeader(user, pass string) string {
	return "Basic " + basicAuth(user, pass)
}

func basicAuth(user, pass string) string {
	return encodeBase64(user + ":" + pass)
}

func encodeBase64(v string) string {
	return base64.StdEncoding.EncodeToString([]byte(v))
}

func apiKeyAuth(key string) string {
	return "ApiKey " + key
}

func userManagerTest(t *testing.T, handler *mux.Router) {
	option.Testing.DisableAuthorization = false
	baseURL = fmt.Sprintf("http://127.0.0.1:%d", option.General.Port)

	_, _, err := authpkg.AddAdminUser(context.Background(), adminUser, adminPass)
	if err != nil {
		t.Fatal("failed to add admin user")
	}

	testAddUser(t, handler)
	testUpdateUser(t, handler)
	testAddAPIKeys(t, handler)

	testListUsers(t, handler)
	testListAPIKeys(t, handler)

	testRequestByUser(t, handler)
	testRequestByAPIKeys(t, handler)
	testRequestByJWTToken(t, handler)

	testDeleteAPIKeys(t, handler)
	testDeleteUsers(t, handler)

}

func testAddUser(t *testing.T, handler *mux.Router) {
	apitest.New().
		Handler(handler).
		Post(baseURL+"/api/v1/users").
		Header("Authorization", basicAuthHeader(adminUser, adminPass)).
		JSON(map[string]any{
			"username": testUser,
			"password": oldPass,
		}).
		Expect(t).
		Status(200).
		End()
}

func testUpdateUser(t *testing.T, handler *mux.Router) {
	// update user password
	apitest.New().
		Handler(handler).
		Put(baseURL+"/api/v1/users").
		Header("Authorization", basicAuthHeader(adminUser, adminPass)).
		JSON(map[string]any{
			"username": testUser,
			"password": testPass,
		}).
		Expect(t).
		Status(200).
		End()

		// update user roles
	apitest.New().
		Handler(handler).
		Put(baseURL+"/api/v1/users").
		Header("Authorization", basicAuthHeader(adminUser, adminPass)).
		JSON(map[string]any{
			"username": testUser,
			"roles":    []string{"default_role"},
		}).
		Expect(t).
		Status(200).
		End()
}

func testAddAPIKeys(t *testing.T, handler *mux.Router) {
	for user, auth := range basicAuths {
		var rsp map[string]any
		apitest.New().
			Handler(handler).
			Post(baseURL+"/api/v1/users/api_keys").
			Header("Authorization", auth).
			JSON(map[string]any{
				"key_name":    "test_key",
				"expire_time": -1,
			}).
			Expect(t).
			Status(200).
			Assert(func(res *http.Response, req *http.Request) error {

				return json.NewDecoder(res.Body).Decode(&rsp)
			}).
			End()
		keyID := rsp["key_id"].(string)
		encoded := rsp["encoded"].(string)
		apiKeyByUser[user] = &apiKeyInfo{
			keyID:   keyID,
			encoded: encoded,
		}
	}
}

func testListUsers(t *testing.T, handler *mux.Router) {
	for user, auth := range basicAuths {
		if user == testUser {
			apitest.New().
				Handler(handler).
				Get(baseURL+"/api/v1/users").
				Header("Authorization", auth).
				JSON(map[string]any{
					"limit": 100,
				}).
				Expect(t).
				Status(403).
				End()
		} else {
			apitest.New().
				Handler(handler).
				Get(baseURL+"/api/v1/users").
				Header("Authorization", auth).
				JSON(map[string]any{
					"limit": 100,
				}).
				Expect(t).
				Status(200).
				End()

		}
	}
}

func testListAPIKeys(t *testing.T, handler *mux.Router) {
	for user, auth := range basicAuths {
		var keys []map[string]any
		apitest.New().
			Handler(handler).
			Get(baseURL+"/api/v1/users/api_keys").
			Header("Authorization", auth).
			Expect(t).
			Status(200).
			Assert(func(res *http.Response, req *http.Request) error {

				return json.NewDecoder(res.Body).Decode(&keys)
			}).
			End()

		keyID := apiKeyByUser[user].keyID
		found := false
		for _, k := range keys {
			if k["key_id"] == keyID {
				found = true
				break
			}
		}

		if !found {
			t.Fatal("api key not found")
		}
	}
}

func testRequestByUser(t *testing.T, handler *mux.Router) {
	for user, auth := range basicAuths {
		uid, err := uuid.NewUUID()
		if err != nil {
			t.Fatalf("failed to generate base id: %v", err)
		}
		baseID := uid.String()

		apitest.New().
			Handler(handler).
			Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
			Header("Authorization", auth).
			Expect(t).
			Status(200).
			End()

		var baseIDs []string
		apitest.New().
			Handler(handler).
			Get(baseURL+"/api/v1/users/bases").
			Header("Authorization", auth).
			Expect(t).
			Status(200).
			Assert(func(res *http.Response, req *http.Request) error {

				return json.NewDecoder(res.Body).Decode(&baseIDs)
			}).
			End()

		found := false
		for _, id := range baseIDs {
			if baseID == id {
				found = true
				break
			}
		}
		if !found {
			t.Fatal("base not found")
		}

		if user == adminUser {
			apitest.New().
				Handler(handler).
				Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
				Header("Authorization", basicAuthHeader(testUser, testPass)).
				Expect(t).
				Status(403).
				End()
		}

		apitest.New().
			Handler(handler).
			Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
			Header("Authorization", auth).
			Expect(t).
			Status(200).
			End()
	}
}

func testRequestByAPIKeys(t *testing.T, handler *mux.Router) {
	for user, keyInfo := range apiKeyByUser {
		uid, err := uuid.NewUUID()
		if err != nil {
			t.Fatalf("failed to generate base id: %v", err)
		}
		baseID := uid.String()

		authKey := apiKeyAuth(keyInfo.encoded)
		apitest.New().
			Handler(handler).
			Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
			Header("Authorization", authKey).
			Expect(t).
			Status(200).
			End()

		var baseIDs []string
		apitest.New().
			Handler(handler).
			Get(baseURL+"/api/v1/users/bases").
			Header("Authorization", authKey).
			Expect(t).
			Status(200).
			Assert(func(res *http.Response, req *http.Request) error {

				return json.NewDecoder(res.Body).Decode(&baseIDs)
			}).
			End()

		found := false
		for _, id := range baseIDs {
			if baseID == id {
				found = true
				break
			}
		}
		if !found {
			t.Fatal("base not found")
		}

		if user == adminUser {
			apitest.New().
				Handler(handler).
				Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
				Header("Authorization", apiKeyAuth(apiKeyByUser[testUser].encoded)).
				Expect(t).
				Status(403).
				End()
		}

		apitest.New().
			Handler(handler).
			Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
			Header("Authorization", authKey).
			Expect(t).
			Status(200).
			End()
	}
}

func testRequestByJWTToken(t *testing.T, handler *mux.Router) {
	uid, err := uuid.NewUUID()
	if err != nil {
		t.Fatalf("failed to generate base id: %v", err)
	}
	baseID := uid.String()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
		Header("Authorization", basicAuthHeader(testUser, testPass)).
		Expect(t).
		Status(200).
		End()

	var tokenRsp map[string]any
	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/jwt-token", baseURL, baseID)).
		Header("Authorization", basicAuthHeader(testUser, testPass)).
		JSON(map[string]any{
			"tables":      []string{"jwt_allowed"},
			"permissions": []string{"all"},
		}).
		Expect(t).
		Status(200).
		Assert(func(res *http.Response, req *http.Request) error {
			return json.NewDecoder(res.Body).Decode(&tokenRsp)
		}).
		End()

	jwtToken, ok := tokenRsp["jwt_token"].(string)
	if !ok || jwtToken == "" {
		t.Fatal("jwt token not found")
	}
	jwtAuth := "Bearer " + jwtToken

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, baseID)).
		Header("Authorization", jwtAuth).
		JSON(map[string]any{
			"table_name": "jwt_allowed",
		}).
		Expect(t).
		Status(200).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/columns", baseURL, baseID)).
		Header("Authorization", jwtAuth).
		JSON(map[string]any{
			"table_name":  "jwt_allowed",
			"column_name": "name",
			"column_type": "text",
		}).
		Expect(t).
		Status(200).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/rows", baseURL, baseID)).
		Header("Authorization", jwtAuth).
		JSON(map[string]any{
			"table_name": "jwt_allowed",
			"rows": []map[string]any{{
				"name": "jwt row",
			}},
		}).
		Expect(t).
		Status(200).
		End()

	rows, _, err := execOnBase(baseID, "SELECT name FROM jwt_allowed WHERE name = 'jwt row'", nil, optimizer.Flags{})
	if err != nil {
		t.Fatalf("failed to query inserted jwt row: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 inserted jwt row, got %d", len(rows))
	}

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, baseID)).
		Header("Authorization", jwtAuth).
		JSON(map[string]any{
			"table_name": "jwt_denied",
		}).
		Expect(t).
		Status(403).
		End()

	otherUID, err := uuid.NewUUID()
	if err != nil {
		t.Fatalf("failed to generate second base id: %v", err)
	}
	otherBaseID := otherUID.String()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/base", baseURL, otherBaseID)).
		Header("Authorization", basicAuthHeader(testUser, testPass)).
		Expect(t).
		Status(200).
		End()

	apitest.New().
		Handler(handler).
		Post(fmt.Sprintf("%s/api/v1/%s/tables", baseURL, otherBaseID)).
		Header("Authorization", jwtAuth).
		JSON(map[string]any{
			"table_name": "cross_base",
		}).
		Expect(t).
		Status(403).
		End()

	apitest.New().
		Handler(handler).
		Get(fmt.Sprintf("%s/api/v1/%s/metadata", baseURL, baseID)).
		Header("Authorization", jwtAuth).
		Expect(t).
		Status(403).
		End()

	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, otherBaseID)).
		Header("Authorization", basicAuthHeader(testUser, testPass)).
		Expect(t).
		Status(200).
		End()

	apitest.New().
		Handler(handler).
		Delete(fmt.Sprintf("%s/api/v1/%s/base", baseURL, baseID)).
		Header("Authorization", basicAuthHeader(testUser, testPass)).
		Expect(t).
		Status(200).
		End()
}

func testDeleteAPIKeys(t *testing.T, handler *mux.Router) {
	for user, auth := range basicAuths {
		keyInfo := apiKeyByUser[user]
		apitest.New().
			Handler(handler).
			Delete(baseURL+"/api/v1/users/api_keys").
			Header("Authorization", auth).
			JSON(map[string]any{
				"ids": []string{keyInfo.keyID},
			}).
			Expect(t).
			Status(200).
			End()
	}
}

func testDeleteUsers(t *testing.T, handler *mux.Router) {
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

	apitest.New().
		Handler(handler).
		Delete(baseURL+"/api/v1/users").
		Header("Authorization", basicAuthHeader(adminUser, adminPass)).
		JSON(map[string]any{
			"username": adminUser,
		}).
		Expect(t).
		Status(200).
		End()
}
