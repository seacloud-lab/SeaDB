package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/mux"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"
	"github.com/steinfletcher/apitest"
)

var (
	dtableServerUrl string
	apiTestUUID     string
)

var (
	UpdateRowsMockPUT    *apitest.Mock
	DeleteRowsMockDELETE *apitest.Mock
)

func initMock() error {
	dtableServerUrl = option.DTableCache.DTableServerUrl
	apiTestUUID = testdata["api-test"]

	UpdateRowsMockPUT = apitest.NewMock().
		Put(dtableServerUrl + `/api/v2/internal/dtables/` + apiTestUUID + `/batch-update-rows/?from=dtable-db`).
		RespondWith().
		Status(http.StatusOK).
		End()

	DeleteRowsMockDELETE = apitest.NewMock().
		Delete(dtableServerUrl + `/api/v2/internal/dtables/` + apiTestUUID + `/batch-delete-rows/?from=dtable-db`).
		RespondWith().
		Status(http.StatusOK).
		End()

	return nil
}

func createTokenStr(UUID string, isAdmin bool) (string, error) {
	key := []byte(option.General.PrivateKey)
	claims := utils.Claims{
		Exp:        time.Now().Add(5 * time.Minute).Unix(),
		DtableUUID: UUID,
		UserName:   "test@auth.local",
		IsDBAdmin:  isAdmin,
		Permission: "rw",
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, &claims)
	tokenStr, err := token.SignedString(key)
	if err != nil {
		return tokenStr, err
	}
	tokenStr = "Token " + tokenStr
	return tokenStr, nil
}

func TestAPI(t *testing.T) {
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

	// V2 API
	if err := sqlV2Test(t, handler); err != nil {
		t.Errorf("sql v2 test error: %v", err)
	}

	// case
	if err := insertRowsTest(t, handler); err != nil {
		t.Errorf("insetAndDeleteRows test error: %v", err)
	}
	if err := queryTest(t, handler); err != nil {
		t.Errorf("query test error: %v", err)
	}
}

func insertRowsTest(t *testing.T, handler *mux.Router) error {
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/insert-rows/` + apiTestUUID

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
					"check-box_col": true,
					"rate_col":      2,
					"duration_col":  3599,
				},
				{
					"名称":            "InsertR4",
					"check-box_col": false,
					"url_col":       "www.google.com",
				},
			},
		},
	}

	tokenStr, err := createTokenStr(apiTestUUID, false)
	if err != nil {
		return err
	}
	for i, c := range testInsertCases {
		requestBody, err := json.Marshal(c)
		if err != nil {
			return fmt.Errorf("test insert case[%d] error: %w", i, err)
		}
		wantBody := fmt.Sprintf(`{"inserted_row_count":%d}`, len(c.Rows))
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
	defer base.Close(false)
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v1/query/` + apiTestUUID

	testQueryWriteCase := []service.TestQueryBody{
		{
			Sql: "INSERT INTO Table1(名称) VALUES ('其他1')",
		},
		{
			Sql: "UPDATE `Table1` SET `名称`='其他1' WHERE `名称`='12'",
		},
		{
			Sql: "DELETE FROM `Table1` WHERE `名称`='12'",
		},
		{
			Sql: "INSERT INTO Table1(名称) VALUES ('12')",
		},
	}
	testQueryReadCase := []service.TestQueryBody{

		{
			Sql: "SELECT `名称` FROM Table1 WHERE `名称`='12'",
		},
	}

	tokenStr, err := createTokenStr(apiTestUUID, false)
	if err != nil {
		return err
	}

	for i, c := range testQueryWriteCase {
		requestBody, err := json.Marshal(c)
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
		requestBody, err := json.Marshal(c)
		if err != nil {
			return fmt.Errorf("test query select case[%d] error: %w", i, err)
		}
		/*
					wantBody := `{
			    "error_message": "",
			    "success": true,
			    "metadata": [
			        {
			            "id": "0000",
			            "key": "0000",
			            "name": "名称",
			            "type": "text",
			            "data": null,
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
			}`
		*/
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

func sqlV2Test(t *testing.T, handler *mux.Router) error {
	base, err := basemanager.GetBase(apiTestUUID, false)
	if err != nil {
		return err
	}
	defer base.Close(false)
	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("%s:%d", `http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + apiTestUUID + `/sql/`

	testQueryWriteCase := []service.TestQueryBody{
		{
			Sql: "INSERT INTO Table1(名称) VALUES ('其他1')",
		},
		{
			Sql: "UPDATE `Table1` SET `名称`='其他1' WHERE `名称`='12'",
		},
		{
			Sql: "DELETE FROM `Table1` WHERE `名称`='12'",
		},
		{
			Sql: "INSERT INTO Table1(名称) VALUES ('12')",
		},
	}
	testQueryReadCase := []service.TestQueryBody{

		{
			Sql: "SELECT `名称` FROM Table1 WHERE `名称`='12'",
		},
	}

	tokenStr, err := createTokenStr(apiTestUUID, false)
	if err != nil {
		return err
	}

	for i, c := range testQueryWriteCase {
		requestBody, err := json.Marshal(c)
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
		requestBody, err := json.Marshal(c)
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
