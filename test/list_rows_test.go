package test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/steinfletcher/apitest"
)

const listRowsServerResult = `
{
	"rows": [
		{
			"name": "AA",
			"longText": "fsfvvcxvvxvzs\n",
			"number": 10,
			"percent": 1,
			"rmb": 100,
			"Dollar": 90,
			"Europe": 300,
			"customMoney": 1000,
			"Comma decimal point": 19925,
			"Long decimal point percentage": 19.92353535,
			"Space thousand": 94534581,
			"person": [
				"c6580a35560244bb9678c70bcdb55df5@auth.local"
			],
			"standard date": "2024-06-04",
			"standard date-time": "2024-06-13 10:35",
			"USA date": "2024-06-14",
			"USA date-time": "2024-06-12 10:35",
			"Europe date": "2024-06-05",
			"Europe date-time": "2024-06-05 10:00",
			"German date": "2024-06-10",
			"German date-time": "2024-06-14 09:30",
			"duration mintue": 5400,
			"duration seconds": 5456,
			"single select": "A",
			"multi select": [
				"B",
				"A",
				"C"
			],
			"pic": [
				"https://www.baidu.com/img/PCtm_d9c8750bed0b3c7d089fa7d55720d6cf.png"
			],
			"email": "asdfsf",
			"URL": "www.google.com",
			"check-box": true,
			"score": 8,
			"location": {
				"province": "江苏省",
				"city": "常州市",
				"district": "新北区",
				"detail": "新南路江南小区19栋2单元22号"
			},
			"crate_time": "2024-06-14T02:35:41.866+00:00",
			"modify_time": "2024-06-14T03:34:25.264+00:00",
			"auto_num": "0001",
			"creator": "c6580a35560244bb9678c70bcdb55df5@auth.local",
			"modifier": "c6580a35560244bb9678c70bcdb55df5@auth.local",
			"dpartment": 2,
			"date &": "14.06.2024 09:30AA",
			"refer date": "2024-06-14 09:30",
			"date add": "15/06/2024",
			"date text formula": "2024-06-14 09:30",
			"now &": "2024-06-15 11:43AAA",
			"today &": "2024-06-15AAA",
			"now text formula": "11:43",
			"today text formula": "06-15"
		},
		{
			"name": "BB",
			"longText": "sdgrthrturx\n",
			"number": 100,
			"percent": 0.001,
			"rmb": 90,
			"Dollar": 120.01,
			"Europe": 1999.1,
			"customMoney": 89.999,
			"Comma decimal point": 121,
			"Long decimal point percentage": 0.8823435,
			"Space thousand": 993450000,
			"person": [
				"c6580a35560244bb9678c70bcdb55df5@auth.local"
			],
			"standard date": "2024-06-14",
			"standard date-time": "2024-06-14 10:35",
			"USA date": "2024-06-03",
			"USA date-time": "2024-06-14 10:35",
			"Europe date": "2024-06-09",
			"Europe date-time": "2024-06-24 08:30",
			"German date": "2024-06-09",
			"German date-time": "2024-06-16 10:00",
			"duration mintue": 326700,
			"duration seconds": 33355,
			"single select": "B",
			"multi select": [
				"C"
			],
			"pic": [
				"http://www.chinanews.com.cn/fileftp/2024/06/2024-06-13/U855P4T47D54283F29951DT20240614085854.jpg"
			],
			"email": "xxzcxc",
			"URL": "http://www.china.com",
			"score": 4,
			"location": {
				"province": "广西壮族自治区",
				"city": "贵港市",
				"district": "覃塘区",
				"detail": "州常村6组12号"
			},
			"crate_time": "2024-06-14T02:35:41.894+00:00",
			"modify_time": "2024-06-14T03:34:26.672+00:00",
			"auto_num": "0002",
			"creator": "c6580a35560244bb9678c70bcdb55df5@auth.local",
			"modifier": "c6580a35560244bb9678c70bcdb55df5@auth.local",
			"dpartment": 1,
			"date &": "16.06.2024 10:00AA",
			"refer date": "2024-06-16 10:00",
			"date add": "17/06/2024",
			"date text formula": "2024-06-16 10:00",
			"now &": "2024-06-15 11:43AAA",
			"today &": "2024-06-15AAA",
			"now text formula": "11:43",
			"today text formula": "06-15"
		}
	]
}
`

func TestListRowsCompare(t *testing.T) {
	p := gomonkey.ApplyFunc(time.Now, func() time.Time {
		s := "2024-06-15T11:43:00Z"
		val, _ := time.Parse(time.RFC3339, s)
		return val
	})
	defer func() {
		p.Reset()
	}()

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

	data, err := os.ReadFile("testdata/list_rows.json")
	if err != nil {
		t.Errorf("failed to read file: %s", err)
		t.FailNow()
	}
	const uuid = "56847e13-0d14-4b5a-a449-32cfcddac876"
	err = bm.SetBase(uuid, data)
	if err != nil {
		t.Errorf("failed to set base: %s", err)
		t.FailNow()
	}

	base, err := bm.GetBase(uuid, false)
	if err != nil {
		t.Errorf("failed to get base: %s", err)
		t.FailNow()
	}
	defer base.Close(false)

	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Errorf("failed to get table: %s", err)
		t.FailNow()
	}

	tokenStr, _ := createTokenStr(uuid, false)
	url := fmt.Sprintf("%s:%d",
		`http://127.0.0.1`, option.General.Port) + `/api/v2/dtables/` + uuid + `/rows/`

	handler := service.NewHTTPRouter()
	res := apitest.New("getLinkV2-test").
		Handler(handler).
		Get(url).
		Query("table_id", table.Id).
		Query("convert_keys", "true").
		Query("convert_link_id", "false").
		Query("convert_date", "true").
		Header("Authorization", tokenStr).
		Expect(t).
		Status(http.StatusOK).
		End().Response

	result, _ := io.ReadAll(res.Body)
	var contentmap map[string]interface{}
	_ = json.Unmarshal(result, &contentmap)

	var expect map[string]interface{}
	_ = json.Unmarshal([]byte(listRowsServerResult), &expect)

	for i, values := range expect["rows"].([]interface{}) {
		for key, v := range values.(map[string]interface{}) {
			actul := contentmap["rows"].([]interface{})[i].(map[string]interface{})[key]
			if key == "_mtime" || key == "_ctime" {
				continue
			}
			if !reflect.DeepEqual(v, actul) {
				t.Errorf("key: %s want: %v, but got: %v", key, v, actul)
			}
		}
	}
}
