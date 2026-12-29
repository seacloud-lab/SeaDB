package test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
)

var testdata = map[string]string{
	"basic":    "cc9466ee-6286-4244-a01d-ea76851577b4",
	"large":    "161573ac-ca54-4e2f-b42c-57b268f6dbae",
	"update":   "33987221-1eb5-472f-8da7-c4b999410973",
	"metadata": "cc9466ee-6286-4244-a01d-ea76851577b6",
	"api-test": "16c93e0f-9f4a-49c0-b5eb-73cc6de8de4e",
	"join":     "74eba434-2323-41f1-946b-07b92adc13a4",
	"op_log":   "91a377f3-6bce-4e80-a894-b421b28010ce",
}

func TestMain(m *testing.M) {
	defer func() {
		if err := recover(); err != nil {
			os.RemoveAll("testdata/data")
		}
	}()
	os.Exit(testMain(m))
}

func testMain(m *testing.M) int {
	option.Load()
	option.Others.Env = "test"
	option.Storage.DataDir = "testdata/data"
	option.Storage.Backend = "fdb"
	option.SQL.DefaultResultRows = 10000
	utils.MetabaseUUID = "7ef06a73-d3e6-4564-9b53-759fb7aafa80"
	defer clean()

	auth.Init()
	service.Init()
	execute.Init(option.Storage.DataDir)
	optimizer.Init(option.GetDefaultSQLOptions())
	optimizer.EstimateRowSize = true
	if err := initBMBase(testdata); err != nil {
		fmt.Println(err)
		return 1
	}
	worker.Init()

	if err := initMock(); err != nil {
		fmt.Println(err)
		return 1
	}

	return m.Run()
}

func clean() {
	os.RemoveAll("testdata/data")

	for _, baseID := range testdata {
		kv.Drop(baseID)
	}

	templates, _ := metabase.GetAllTemplates(context.Background(), 0, 100)
	for _, template := range templates {
		kv.Drop(template.ID)
	}

	kv.Drop(utils.MetabaseUUID)
}

func initBMBase(files map[string]string) error {
	err := kv.Init()
	if err != nil {
		return fmt.Errorf("failed to initialize kv: %w", err)
	}
	err = bm.Init(true)
	if err != nil {
		return fmt.Errorf("failed to initialize basemanager: %w", err)
	}
	metabase.Init()
	for file, uuid := range files {
		data, err := os.ReadFile("testdata/" + file + ".bm.json")
		if err != nil {
			return fmt.Errorf("failed to init base: %w", err)
		}

		err = bm.SetBase(uuid, data)
		if err != nil {
			err := fmt.Errorf("failed to set base %s: %w", uuid, err)
			return err
		}

		base, err := bm.GetBase(uuid, false)
		if err != nil {
			return fmt.Errorf("failed to init base: %w", err)
		}
		defer base.Close()

		tables, err := base.GetTables(nil)
		if err != nil {
			return fmt.Errorf("failed to init base: %w", err)
		}
		for _, table := range tables {
			if err := table.UpdateStats(false); err != nil {
				return fmt.Errorf("failed to init base: %w", err)
			}
			if err := metabase.UpdateBaseStatsSync(uuid, table.Name); err != nil {
				return fmt.Errorf("failed to update base status: %w", err)
			}
		}
	}

	return nil
}

type Row map[string]sonic.NoCopyRawMessage

func execOnBase(name, sql string, params []interface{}, flags optimizer.Flags) ([]Row, *sqltypes.OutputMetadata, error) {
	uuid := testdata[name]
	node, err := parser.Parse(sql)
	if err != nil {
		err := fmt.Errorf("failed to parse sql statemnt %s: %v", sql, err)
		return nil, nil, err
	}

	kvBase, _ := bm.GetBase(uuid, false)
	if kvBase != nil {
		defer kvBase.Close()
	}

	var (
		ctx  = context.Background()
		meta *sqltypes.OutputMetadata
		exec *execute.ExecPlanNode
	)
	bases := optimizer.NewBases()
	bases.KV[kvBase.ID] = kvBase
	switch x := node.(type) {
	case *ast.SelectStmt:
		meta, exec, err = optimizer.OptimizeSelectStmt(ctx, x, params, bases, flags, nil)
	case *ast.ExplainStmt:
		meta, exec, err = optimizer.OptimizeExplainStmt(ctx, x, params, bases, flags)
	case *ast.InsertStmt:
		exec, err = optimizer.OptimizeInsertStmt(ctx, x, params, kvBase, true, "", "", nil)
	case *ast.UpdateStmt:
		exec, err = optimizer.OptimizeUpdateStmt(ctx, x, params, kvBase, "", "", nil)
	case *ast.DeleteStmt:
		exec, err = optimizer.OptimizeDeleteStmt(ctx, x, params, kvBase, "", nil)
	default:
		err = fmt.Errorf("unsupported statement: %T", node)
	}
	if err != nil {
		err := fmt.Errorf("failed to generate exec plan: %s: %v", sql, err)
		return nil, nil, err
	}
	defer optimizer.ReleaseHashJoinMemory(exec.MemSize)

	data, err := execute.Execute(exec)
	if err != nil {
		err := fmt.Errorf("failed to execute plan: %s: %v", sql, err)
		return nil, nil, err
	}
	var rows []Row
	switch node.(type) {
	// Only SELECT and EXPLAIN statements return rows.
	case *ast.SelectStmt, *ast.ExplainStmt:
		if err := sonic.Unmarshal(data, &rows); err != nil {
			return nil, nil, err
		}
	}

	return rows, meta, nil
}

func run(sql string) {
	runOnBase("basic", sql, optimizer.Flags{})
}

func runLoopJoin(sql string) {
	runOnBase("basic", sql, optimizer.Flags{OnlyLoopJoin: true})
}

func runMergeJoin(sql string) {
	runOnBase("basic", sql, optimizer.Flags{OnlyMergeJoin: true})
}

func runHashJoin(sql string) {
	runOnBase("basic", sql, optimizer.Flags{OnlyHashJoin: true})
}

func runExplains(name, sql string) string {
	rows, meta, err := execOnBase(name, sql, nil, optimizer.Flags{})
	if err != nil {
		return fmt.Sprintln("error: ", err)
	}

	var buf bytes.Buffer
	for _, row := range rows {
		for i, col := range meta.Columns {
			if i > 0 {
				fmt.Fprint(&buf, " | ")
			}
			var val interface{}
			sonic.Unmarshal(row[col.Key], &val)
			fmt.Fprint(&buf, val)
		}
	}
	return buf.String()
}

func runConvertKeys(sql string) {
	flags := optimizer.Flags{ConvertKeys: true}
	runOnBase("basic", sql, flags)
}

func runLarge(sql string) {
	flags := optimizer.Flags{ConvertKeys: true}
	runOnBase("large", sql, flags)
}

func runOnBase(name, sql string, flags optimizer.Flags) {
	rows, meta, err := execOnBase(name, sql, nil, flags)
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	for _, row := range rows {
		for i, col := range meta.Columns {
			if col.Key == "_locked" || col.Key == "_locked_by" {
				continue
			}
			if i > 0 {
				fmt.Print(" | ")
			}
			fmt.Print(string(row[col.ID]))
		}
		fmt.Print("\n")
	}
}

func Example_fields_1() {
	run("SELECT sum + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_2() {
	run("SELECT sum + 1 AS s FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_3() {
	run("SELECT sum * 2 FROM tb_name;")
	// Unordered output:
	// 4
	// 6
	// 2
	// 6
	// 8
	// null
}

func Example_fields_4() {
	run("SELECT sum / 3 FROM tb_name;")
	// Unordered output:
	// 0.6666666666666666
	// 1
	// 0.3333333333333333
	// 1
	// 1.3333333333333333
	// null
}

func Example_fields_5() {
	run("SELECT * FROM tb;")
	// Unordered output:
	// 1 | "a" | "PTWVbJU5QuKbuExroCscLQ" | "111" | 1 | ["260574","367038"] | "2021-05-25T10:30:00Z" | 111.1
	// 2 | "b" | "ScvauIjZTp2DExQdQV4EAw" | "222" | 1 | ["110234","633493"] | "2021-05-26T10:00:00Z" | 222.2
	// 3 | "c" | "LrBys4mDTA-WT4GAMUJJnA" | "333" | 2 | ["260574","367038"] | "2021-05-26T08:30:00Z" | 333
	// 4 | "d" | "RQSKRydKTlKVZ7NXkzK0Gg" | "444" | 2 | ["110234","633493"] | "2021-05-26T11:30:00Z" | 444.1
	// 5 | "e" | "BWjw4_q9RRCAZAzynqgFlA" | "555" | 3 | ["260574","367038"] | "2021-05-26T12:00:00Z" | null
}

func Example_fields_6() {
	run("SELECT sum FROM tb_name;")
	// Unordered output:
	// 2
	// 3
	// 1
	// 3
	// 4
	// null
}

func Example_fields_7() {
	run("SELECT sum, name FROM tb_name;")
	// Unordered output:
	// 2 | "d"
	// 3 | "e"
	// 1 | "a"
	// 3 | "b"
	// 4 | "c"
	// null | null
}

func Example_fields_8() {
	run("SELECT MAX(sum) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_9() {
	run("SELECT MAX(name) FROM tb_name;")
	// Unordered output:
	// "e"
}

func Example_fields_10() {
	run("SELECT MIN(sum) FROM tb_name;")
	// Unordered output:
	// 1
}

func Example_fields_11() {
	run("SELECT COUNT(*) FROM tb_name;")
	// Unordered output:
	// 6
}

func Example_fields_12() {
	run("SELECT COUNT(sum) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_fields_13() {
	run("SELECT COUNT(DISTINCT sum) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_14() {
	run("SELECT SUM(sum) FROM tb_name;")
	// Unordered output:
	// 13
}

func Example_fields_15() {
	run("SELECT SUM(DISTINCT sum) FROM tb_name;")
}

func Example_fields_16() {
	run("SELECT AVG(sum) FROM tb_name;")
	// Unordered output:
	// 2.6
}

func Example_fields_17() {
	run("SELECT AVG(DISTINCT sum) FROM tb_name;")
	// Unordered output:
	// 2.5
}

func Example_fields_18() {
	run("SELECT sum FROM tb_name ORDER BY sum LIMIT 2;")
	// Unordered output:
	// null
	// 1
}

func Example_fields_19() {
	run("SELECT sum FROM tb_name ORDER BY sum LIMIT 1 OFFSET 2;")
	// Unordered output:
	// 2
}

func Example_fields_23() {
	run("SELECT sum FROM tb_name LIMIT 0;")
	// Unordered output:
}

func Example_fields_32() {
	run("SELECT duration FROM tb_name;")
	// Unordered output:
	// 6000
	// null
	// 108000
	// 3600
	// 1800
	// null
}

func Example_fields_33() {
	run("SELECT duration + 1 FROM tb_name;")
	// Unordered output:
	// 6001
	// null
	// 108001
	// 3601
	// 1801
	// null
}

func Example_fields_34() {
	run("SELECT duration > 3600 FROM tb_name;")
	// Unordered output:
	// true
	// false
	// true
	// false
	// false
	// false
}

func Example_fields_35() {
	run("SELECT duration / 2 FROM tb_name;")
	// Unordered output:
	// 3000
	// null
	// 54000
	// 1800
	// 900
	// null
}

func Example_fields_int_1() {
	run("SELECT sum_int + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_int_float_1() {
	run("SELECT sum_int + 1.0 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_int_2() {
	run("SELECT sum_int + 1 AS s FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_int_float_2() {
	run("SELECT sum_int + 1.0 AS s FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_int_3() {
	run("SELECT sum_int * 2 FROM tb_name;")
	// Unordered output:
	// 4
	// 6
	// 2
	// 6
	// 8
	// null
}

func Example_fields_int_float_3() {
	run("SELECT sum_int * 2.0 FROM tb_name;")
	// Unordered output:
	// 4
	// 6
	// 2
	// 6
	// 8
	// null
}

func Example_fields_int_4() {
	run("SELECT sum_int / 3 FROM tb_name;")
	// Unordered output:
	// 0
	// 1
	// 0
	// 1
	// 1
	// null
}

func Example_fields_int_float_4() {
	run("SELECT sum_int / 3.0 FROM tb_name;")
	// Unordered output:
	// 0.6666666666666666
	// 1
	// 0.3333333333333333
	// 1
	// 1.3333333333333333
	// null
}

func Example_fields_int_5() {
	run("SELECT sum_int FROM tb_name;")
	// Unordered output:
	// 2
	// 3
	// 1
	// 3
	// 4
	// null
}

func Example_fields_int_6() {
	run("SELECT MAX(sum_int) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_int_7() {
	run("SELECT MIN(sum_int) FROM tb_name;")
	// Unordered output:
	// 1
}

func Example_fields_int_8() {
	run("SELECT COUNT(sum_int) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_fields_int_9() {
	run("SELECT COUNT(DISTINCT sum_int) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_int_10() {
	run("SELECT SUM(sum_int) FROM tb_name;")
	// Unordered output:
	// 13
}

func Example_fields_int_11() {
	run("SELECT SUM(DISTINCT sum_int) FROM tb_name;")
}

func Example_fields_int_12() {
	run("SELECT AVG(sum_int) FROM tb_name;")
	// Unordered output:
	// 2.6
}

func Example_fields_int_13() {
	run("SELECT AVG(DISTINCT sum_int) FROM tb_name;")
	// Unordered output:
	// 2.5
}

func Example_fields_int_14() {
	run("SELECT sum_int FROM tb_name ORDER BY sum_int LIMIT 2;")
	// Unordered output:
	// null
	// 1
}

func Example_fields_int_15() {
	run("SELECT sum_int FROM tb_name ORDER BY sum_int LIMIT 1 OFFSET 2;")
	// Unordered output:
	// 2
}

func Example_fields_int_16() {
	run("SELECT sum_int FROM tb_name LIMIT 0;")
	// Unordered output:
}

func Example_fields_float_1() {
	run("SELECT sum_float32 + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_float_float_1() {
	run("SELECT sum_float32 + 1.0 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_float_2() {
	run("SELECT sum_float32 + 1 AS s FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_float_float_2() {
	run("SELECT sum_float32 + 1.0 AS s FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 4
	// 5
	// null
}

func Example_fields_float_3() {
	run("SELECT sum_float32 * 2 FROM tb_name;")
	// Unordered output:
	// 4
	// 6
	// 2
	// 6
	// 8
	// null
}

func Example_fields_float_float_3() {
	run("SELECT sum_float32 * 2.0 FROM tb_name;")
	// Unordered output:
	// 4
	// 6
	// 2
	// 6
	// 8
	// null
}

func Example_fields_float_4() {
	run("SELECT sum_float32 / 3 FROM tb_name;")
	// Unordered output:
	// 0.6666667
	// 1
	// 0.33333334
	// 1
	// 1.3333334
	// null
}

func Example_fields_float_float_4() {
	run("SELECT sum_float32 / 3.0 FROM tb_name;")
	// Unordered output:
	// 0.6666666666666666
	// 1
	// 0.3333333333333333
	// 1
	// 1.3333333333333333
	// null
}

func Example_fields_float_5() {
	run("SELECT sum_float32 FROM tb_name;")
	// Unordered output:
	// 2
	// 3
	// 1
	// 3
	// 4
	// null
}

func Example_fields_float_6() {
	run("SELECT MAX(sum_float32) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_float_7() {
	run("SELECT MIN(sum_float32) FROM tb_name;")
	// Unordered output:
	// 1
}

func Example_fields_float_8() {
	run("SELECT COUNT(sum_float32) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_fields_float_9() {
	run("SELECT COUNT(DISTINCT sum_float32) FROM tb_name;")
	// Unordered output:
	// 4
}

func Example_fields_float_10() {
	run("SELECT SUM(sum_float32) FROM tb_name;")
	// Unordered output:
	// 13
}

func Example_fields_float_11() {
	run("SELECT SUM(DISTINCT sum_float32) FROM tb_name;")
}

func Example_fields_float_12() {
	run("SELECT AVG(sum_float32) FROM tb_name;")
	// Unordered output:
	// 2.6
}

func Example_fields_float_13() {
	run("SELECT AVG(DISTINCT sum_float32) FROM tb_name;")
	// Unordered output:
	// 2.5
}

func Example_fields_float_14() {
	run("SELECT sum_float32 FROM tb_name ORDER BY sum_int LIMIT 2;")
	// Unordered output:
	// null
	// 1
}

func Example_fields_float_15() {
	run("SELECT sum_float32 FROM tb_name ORDER BY sum_int LIMIT 1 OFFSET 2;")
	// Unordered output:
	// 2
}

func Example_fields_float_16() {
	run("SELECT sum_float32 FROM tb_name LIMIT 0;")
	// Unordered output:
}

func Example_table_scan_offset() {
	run("SELECT id,name FROM tb_name LIMIT 3 OFFSET 2;")
	// Unordered output:
	// "111" | "a"
	// "222" | "b"
	// "333" | "c"
}

func Example_table_scan_offset_where() {
	run("SELECT id,name FROM tb_name WHERE id <> '111' AND name <> 'a' LIMIT 3 OFFSET 1;")
	// Unordered output:
	// "555" | "e"
	// "222" | "b"
	// "333" | "c"
}

func Example_index_scan_offset() {
	run("SELECT sum FROM tb_name ORDER BY sum LIMIT 3 OFFSET 2;")
	// Unordered output:
	// 2
	// 3
	// 3
}

func Example_index_scan_offset_where() {
	run("SELECT sum FROM tb_name WHERE sum > 2 ORDER BY sum LIMIT 3 OFFSET 1;")
	// Unordered output:
	// 3
	// 4
}

func Example_where_1() {
	run("SELECT id FROM tb_name WHERE checkbox is true;")
	// Unordered output:
	// "111"
	// "222"
	// "555"
}

func Example_where_2() {
	run("SELECT checkbox FROM tb_name WHERE checkbox is true;")
	// Unordered output:
	// true
	// true
	// true
}

func Example_where_3() {
	run("SELECT id FROM tb_name WHERE single = '111';")
	// Unordered output:
	// "111"
	// "222"
	// "444"
}

func Example_where_4() {
	run("SELECT single FROM tb_name WHERE single = '111';")
	// Unordered output:
	// "155697"
	// "155697"
	// "155697"
}

func Example_where_9() {
	run("SELECT id FROM tb_name WHERE sum = 3;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_10() {
	run("SELECT id FROM tb_name WHERE sum > 2;")
	// Unordered output:
	// "222"
	// "333"
	// "555"
}

func Example_where_11() {
	run("SELECT id FROM tb_name WHERE sum+1=3;")
	// Unordered output:
	// "444"
}

func Example_where_12() {
	run("SELECT id FROM tb_name WHERE sum/2=1;")
	// Unordered output:
	// "444"
}

func Example_where_13() {
	run("SELECT id FROM tb_name WHERE sum-2=1;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_14() {
	run("SELECT id FROM tb_name WHERE sum*2=4;")
	// Unordered output:
	// "444"
}

func Example_where_15() {
	run("SELECT id FROM tb_name WHERE (sum+1)*2=4;")
	// Unordered output:
	// "111"
}

func Example_where_16() {
	run("SELECT id FROM tb_name WHERE sum BETWEEN 2 AND 3;")
	// Unordered output:
	// "222"
	// "444"
	// "555"
}

func Example_where_17() {
	run("SELECT id FROM tb_name WHERE sum NOT BETWEEN 2 AND 3;")
	// Unordered output:
	// "111"
	// "333"
	// null
}

func Example_where_18() {
	run("SELECT id FROM tb_name WHERE id like '%11%';")
	// Unordered output:
	// "111"
}

func Example_where_19() {
	run("SELECT id FROM tb_name WHERE id NOT like '%11%';")
	// Unordered output:
	// "444"
	// "555"
	// "222"
	// "333"
	// null
}

func Example_where_20() {
	run("SELECT id FROM tb_name WHERE id like '%22';")
	// Unordered output:
	// "222"
}

func Example_where_21() {
	run("SELECT id FROM tb_name WHERE id like '33%';")
	// Unordered output:
	// "333"
}

func Example_where_22() {
	run("SELECT id FROM tb_name WHERE id like '444';")
	// Unordered output:
	// "444"
}

func Example_where_23() {
	run("SELECT id FROM tb_name WHERE id like '5_5';")
	// Unordered output:
	// "555"
}

func Example_where_29() {
	run("SELECT id FROM tb WHERE multi IN ('111','222');")
	// Unordered output:
	// "111"
	// "333"
	// "555"
}

func Example_where_30() {
	run("SELECT id FROM tb WHERE multi NOT IN ('111','222');")
	// Unordered output:
	// "222"
	// "444"
}

func Example_where_31() {
	run("SELECT id FROM tb WHERE multi IN ('333','444');")
	// Unordered output:
	// "222"
	// "444"
}

func Example_where_32() {
	run("SELECT id FROM tb WHERE multi NOT IN ('333','444');")
	// Unordered output:
	// "111"
	// "333"
	// "555"
}

func Example_where_33() {
	run("SELECT id FROM tb WHERE time BETWEEN '2021-05-25 00:00:00' AND '2021-05-26 11:00:00';")
	// Unordered output:
	// "111"
	// "222"
	// "333"
}

func Example_where_34() {
	run("SELECT id FROM tb WHERE time NOT BETWEEN '2021-05-25 00:00:00' AND '2021-05-26 11:00:00';")
	// Unordered output:
	// "444"
	// "555"
}

func Example_where_35() {
	run("SELECT id FROM tb WHERE time BETWEEN '2021-05-25' AND '2021-05-26 11:00:00';")
	// Unordered output:
	// "111"
	// "222"
	// "333"
}

func Example_where_36() {
	run("SELECT id FROM tb WHERE time < '2021-05-26';")
	// Unordered output:
	// "111"
}

func Example_where_37() {
	run("SELECT id FROM tb_name WHERE single <> '111';")
	// Unordered output:
	// "555"
	// "333"
	// null
}

func Example_where_38() {
	run("SELECT single FROM tb_name WHERE single != '111';")
	// Unordered output:
	// null
	// null
	// null
}

func Example_where_41() {
	run("SELECT id FROM tb_name WHERE sum/0 = 1;")
	// Unordered output:
}

func Example_where_42() {
	run("SELECT id FROM tb_name WHERE sum%0 = 1;")
	// Unordered output:
}

func Example_where_46() {
	run("SELECT id FROM tb WHERE id IN ('333','444');")
	// Unordered output:
	// "333"
	// "444"
}

func Example_where_47() {
	run("SELECT id FROM tb WHERE id NOT IN ('333','444');")
	// Unordered output:
	// "111"
	// "222"
	// "555"
}

func Example_where_48() {
	run("SELECT id FROM tb_name WHERE multiple HAS ANY OF ('333','444');")
	// Unordered output:
	// "111"
	// "222"
	// "333"
	// "444"
}

func Example_where_49() {
	run("SELECT id FROM tb_name WHERE multiple HAS ALL OF ('333','444');")
	// Unordered output:
	// "111"
}

func Example_where_50() {
	run("SELECT id FROM tb_name WHERE multiple HAS NONE OF ('333','444');")
	// Unordered output:
	// "555"
	// null
}

func Example_where_51() {
	run("SELECT id FROM tb_name WHERE multiple IS EXACTLY ('333','444');")
	// Unordered output:
	// "111"
}

func Example_where_52() {
	run("SELECT id FROM tb_name WHERE abs(abs(`sum`))+1=2;")
	// Unordered output:
	// "111"
}

func Example_where_53() {
	run("SELECT `date`, count(`date`) FROM tb_name group by `date`;")
	// Unordered output:
	// "2021-04-28T00:00:00Z" | 1
	// "2021-05-04T00:00:00Z" | 1
	// "2021-05-05T00:00:00Z" | 1
	// "2021-05-12T00:00:00Z" | 1
	// "2021-05-13T00:00:00Z" | 1
	// null | 0
}

func Example_where_54() {
	run("SELECT MIN(`date`) FROM tb_name;")
	// Unordered output:
	// "2021-04-28T00:00:00Z"
}

func Example_where_55() {
	run("SELECT MAX(`date`) FROM tb_name;")
	// Unordered output:
	// "2021-05-13T00:00:00Z"
}

func Example_where_62() {
	run("SELECT `date` FROM tb_name where `date` = '2021-05-05T00:00:00Z';")
	// Unordered output:
	// "2021-05-05T00:00:00Z"
}

func Example_where_63() {
	run("SELECT duration FROM tb_name where duration BETWEEN 1800 AND 6000;")
	// Unordered output:
	// 6000
	// 3600
	// 1800
}

func Example_where_64() {
	run("SELECT duration FROM tb_name where duration/2 > 3000;")
	// Unordered output:
	// 108000
}

func Example_where_65() {
	run("SELECT duration FROM tb_name where duration <> 6000;")
	// Unordered output:
	// null
	// 108000
	// 3600
	// 1800
	// null
}

func Example_where_66() {
	run("SELECT * FROM tb_name as t1 where t1.sum = 3 OR sum = 2;")
	// Unordered output:
	// 1 | "d" | "RuPGfYmCQEa6foFIxvhthw" | 2 | 2 | 2 | "444" | false | "2021-05-05T00:00:00Z" | "155697" | null | null | ["462663"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 6000 | null | null | null | null | ["111","222"] | [111.1,222.2,345.678,555] | [111,222,333] | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"] | [true,false] | 3
	// 2 | "e" | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 3 | 3 | "555" | true | "2021-05-04T00:00:00Z" | null | null | null | null | null | null | null | null | null | null | null | null | ["333"] | [333,1] | [333] | ["2025-08-07T10:01:11Z"] | [true] | 3
	// 4 | "b" | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 3 | 3 | "222" | true | "2021-05-12T00:00:00Z" | "155697" | null | null | ["376384"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 3600 | null | null | null | null | ["111"] | null | null | null | [false] | 3
}

func Example_where_67() {
	run("SELECT list_int,list_float,list_bool,list_time,list_text FROM tb_name;")
	// Unordered output:
	// [111,222,333] | [111.1,222.2,345.678,555] | [true,false] | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"] | ["111","222"]
	// [333] | [333,1] | [true] | ["2025-08-07T10:01:11Z"] | ["333"]
	// [111,222] | [111.1,222.2] | [true] | null | null
	// null | null | [false] | null | ["111"]
	// null | null | null | null | null
	// null | null | null | null | null
}

func Example_where_68() {
	run("SELECT _pk, list_text FROM tb_name WHERE id IS NULL;")
	// Unordered output:
	// 6 | null
}

func Example_where_69() {
	run("SELECT _pk, list_text FROM tb_name WHERE id IS NOT NULL;")
	// Unordered output:
	// 1 | ["111","222"]
	// 2 | ["333"]
	// 3 | null
	// 4 | ["111"]
	// 5 | null
}

func Example_where_70() {
	run("SELECT _pk, id FROM tb_name WHERE list_text IS NULL;")
	// Unordered output:
	// 3 | "111"
	// 5 | "333"
	// 6 | null
}

func Example_where_71() {
	run("SELECT _pk, id FROM tb_name WHERE list_text IS NOT NULL;")
	// Unordered output:
	// 1 | "444"
	// 2 | "555"
	// 4 | "222"
}

func Example_where_if_formula() {
	run("SELECT id FROM tb_name WHERE IF(checkbox, 1, 0) = 1;")
	// Unordered output:
	// "111"
	// "222"
	// "555"
}

func Example_where_ifs_formula() {
	run("SELECT id FROM tb_name WHERE IFS(checkbox, 1, TRUE(), 0) = 1;")
	// Unordered output:
	// "111"
	// "222"
	// "555"
}

func Example_where_int_1() {
	run("SELECT id FROM tb_name WHERE sum_int = 3;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_int_float_1() {
	run("SELECT id FROM tb_name WHERE sum_int = 3.0;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_int_2() {
	run("SELECT id FROM tb_name WHERE sum_int > 2;")
	// Unordered output:
	// "222"
	// "333"
	// "555"
}

func Example_where_int_float_2() {
	run("SELECT id FROM tb_name WHERE sum_int > 2.0;")
	// Unordered output:
	// "222"
	// "333"
	// "555"
}

func Example_where_int_3() {
	run("SELECT id FROM tb_name WHERE sum_int+1=3;")
	// Unordered output:
	// "444"
}

func Example_where_int_float_3() {
	run("SELECT id FROM tb_name WHERE sum_int+1.0=3.0;")
	// Unordered output:
	// "444"
}

func Example_where_int_4() {
	run("SELECT id FROM tb_name WHERE sum_int/2=1;")
	// Unordered output:
	// "444"
	// "555"
	// "222"
}

func Example_where_int_float_4() {
	run("SELECT id FROM tb_name WHERE sum_int/2.0=1.0;")
	// Unordered output:
	// "444"
}

func Example_where_int_5() {
	run("SELECT id FROM tb_name WHERE sum_int-2=1;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_int_float_5() {
	run("SELECT id FROM tb_name WHERE sum_int-2.0=1.0;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_int_6() {
	run("SELECT id FROM tb_name WHERE sum_int*2=4;")
	// Unordered output:
	// "444"
}

func Example_where_int_float_6() {
	run("SELECT id FROM tb_name WHERE sum_int*2.0=4.0;")
	// Unordered output:
	// "444"
}

func Example_where_int_7() {
	run("SELECT id FROM tb_name WHERE (sum_int+1)*2=4;")
	// Unordered output:
	// "111"
}

func Example_where_int_float_7() {
	run("SELECT id FROM tb_name WHERE (sum_int+1.0)*2.0=4.0;")
	// Unordered output:
	// "111"
}

func Example_where_int_8() {
	run("SELECT id FROM tb_name WHERE sum_int BETWEEN 2 AND 3;")
	// Unordered output:
	// "222"
	// "444"
	// "555"
}

func Example_where_int_float_8() {
	run("SELECT id FROM tb_name WHERE sum_int BETWEEN 2 AND 3;")
	// Unordered output:
	// "222"
	// "444"
	// "555"
}

func Example_where_int_9() {
	run("SELECT id FROM tb_name WHERE sum_int NOT BETWEEN 2 AND 3;")
	// Unordered output:
	// "111"
	// "333"
	// null
}

func Example_where_int_float_9() {
	run("SELECT id FROM tb_name WHERE sum_int NOT BETWEEN 2.0 AND 3.0;")
	// Unordered output:
	// "111"
	// "333"
	// null
}

func Example_where_int_10() {
	run("SELECT id FROM tb_name WHERE sum_int/0 = 1;")
	// Unordered output:
}

func Example_where_int_11() {
	run("SELECT id FROM tb_name WHERE sum_int%0 = 1;")
	// Unordered output:
}

func Example_where_int_12() {
	run("SELECT * FROM tb_name as t1 where t1.sum_int = 3 OR sum_int = 2;")
	// Unordered output:
	// 1 | "d" | "RuPGfYmCQEa6foFIxvhthw" | 2 | 2 | 2 | "444" | false | "2021-05-05T00:00:00Z" | "155697" | null | null | ["462663"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 6000 | null | null | null | null | ["111","222"] | [111.1,222.2,345.678,555] | [111,222,333] | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"] | [true,false] | 3
	// 2 | "e" | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 3 | 3 | "555" | true | "2021-05-04T00:00:00Z" | null | null | null | null | null | null | null | null | null | null | null | null | ["333"] | [333,1] | [333] | ["2025-08-07T10:01:11Z"] | [true] | 3
	// 4 | "b" | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 3 | 3 | "222" | true | "2021-05-12T00:00:00Z" | "155697" | null | null | ["376384"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 3600 | null | null | null | null | ["111"] | null | null | null | [false] | 3
}

func Example_where_int_float_12() {
	run("SELECT * FROM tb_name as t1 where t1.sum_int = 3.0 OR sum_int = 2;")
	// 1 | "d" | "RuPGfYmCQEa6foFIxvhthw" | 2 | 2 | "444" | false | "2021-05-05T00:00:00Z" | "155697" | null | null | ["462663"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | "https://www.baidu.com" | "111111@qq.com" | 6000 | 3 | null | null | null | "0004" | null
	// 2 | "e" | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 3 | "555" | true | "2021-05-04T00:00:00Z" | null | null | null | null | null | "https://www.baidu.com" | "222222@qq.com" | null | 3 | null | null | null | "0005" | null
	// 4 | "b" | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 3 | "222" | true | "2021-05-12T00:00:00Z" | "155697" | null | null | ["376384"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | "https://www.google.com" | "12345678@qq.com" | 3600 | 3 | null | null | null | "0002" | null
}

func Example_where_int_13() {
	run("SELECT sum_int FROM tb_name WHERE sum_int IN (2, 3);")
	// Unordered output:
	// 2
	// 3
	// 3
}

func Example_where_int_float_13() {
	run("SELECT sum_int FROM tb_name WHERE sum_int IN (2.0, 3.0);")
	// Unordered output:
	// 2
	// 3
	// 3
}

func Example_where_float_1() {
	run("SELECT id FROM tb_name WHERE sum_float32 = 3;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_float_float_1() {
	run("SELECT id FROM tb_name WHERE sum_float32 = 3.0;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_float_2() {
	run("SELECT id FROM tb_name WHERE sum_float32 > 2;")
	// Unordered output:
	// "222"
	// "333"
	// "555"
}

func Example_where_float_float_2() {
	run("SELECT id FROM tb_name WHERE sum_float32 > 2.0;")
	// Unordered output:
	// "222"
	// "333"
	// "555"
}

func Example_where_float_3() {
	run("SELECT id FROM tb_name WHERE sum_float32+1=3;")
	// Unordered output:
	// "444"
}

func Example_where_float_float_3() {
	run("SELECT id FROM tb_name WHERE sum_float32+1.0=3.0;")
	// Unordered output:
	// "444"
}

func Example_where_float_4() {
	run("SELECT id FROM tb_name WHERE sum_float32/2=1;")
	// Unordered output:
	// "444"
}

func Example_where_float_float_4() {
	run("SELECT id FROM tb_name WHERE sum_float32/2.0=1.0;")
	// Unordered output:
	// "444"
}

func Example_where_float_5() {
	run("SELECT id FROM tb_name WHERE sum_float32-2=1;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_float_float_5() {
	run("SELECT id FROM tb_name WHERE sum_float32-2.0=1.0;")
	// Unordered output:
	// "222"
	// "555"
}

func Example_where_float_6() {
	run("SELECT id FROM tb_name WHERE sum_float32*2=4;")
	// Unordered output:
	// "444"
}

func Example_where_float_float_6() {
	run("SELECT id FROM tb_name WHERE sum_float32*2.0=4.0;")
	// Unordered output:
	// "444"
}

func Example_where_float_7() {
	run("SELECT id FROM tb_name WHERE (sum_float32+1)*2=4;")
	// Unordered output:
	// "111"
}

func Example_where_float_float_7() {
	run("SELECT id FROM tb_name WHERE (sum_float32+1.0)*2.0=4.0;")
	// Unordered output:
	// "111"
}

func Example_where_float_8() {
	run("SELECT id FROM tb_name WHERE sum_float32 BETWEEN 2 AND 3;")
	// Unordered output:
	// "222"
	// "444"
	// "555"
}

func Example_where_float_float_8() {
	run("SELECT id FROM tb_name WHERE sum_float32 BETWEEN 2 AND 3;")
	// Unordered output:
	// "222"
	// "444"
	// "555"
}

func Example_where_float_9() {
	run("SELECT id FROM tb_name WHERE sum_float32 NOT BETWEEN 2 AND 3;")
	// Unordered output:
	// "111"
	// "333"
	// null
}

func Example_where_float_float_9() {
	run("SELECT id FROM tb_name WHERE sum_float32 NOT BETWEEN 2.0 AND 3.0;")
	// Unordered output:
	// "111"
	// "333"
	// null
}

func Example_where_float_10() {
	run("SELECT id FROM tb_name WHERE sum_float32/0 = 1;")
	// Unordered output:
}

func Example_where_float_11() {
	run("SELECT id FROM tb_name WHERE sum_float32%0 = 1;")
	// Unordered output:
}

func Example_where_float_12() {
	run("SELECT * FROM tb_name as t1 where t1.sum_float32 = 3 OR sum_float32 = 2;")
	// Unordered output:
	// 1 | "d" | "RuPGfYmCQEa6foFIxvhthw" | 2 | 2 | 2 | "444" | false | "2021-05-05T00:00:00Z" | "155697" | null | null | ["462663"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 6000 | null | null | null | null | ["111","222"] | [111.1,222.2,345.678,555] | [111,222,333] | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"] | [true,false] | 3
	// 2 | "e" | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 3 | 3 | "555" | true | "2021-05-04T00:00:00Z" | null | null | null | null | null | null | null | null | null | null | null | null | ["333"] | [333,1] | [333] | ["2025-08-07T10:01:11Z"] | [true] | 3
	// 4 | "b" | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 3 | 3 | "222" | true | "2021-05-12T00:00:00Z" | "155697" | null | null | ["376384"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | null | null | 3600 | null | null | null | null | ["111"] | null | null | null | [false] | 3

}

func Example_where_float_float_12() {
	run("SELECT * FROM tb_name as t1 where t1.sum_float32 = 3.0 OR sum_float32 = 2;")
	// 1 | "d" | "RuPGfYmCQEa6foFIxvhthw" | 2 | 2 | "444" | false | "2021-05-05T00:00:00Z" | "155697" | null | null | ["462663"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | "https://www.baidu.com" | "111111@qq.com" | 6000 | 3 | null | null | null | "0004" | null
	// 2 | "e" | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 3 | "555" | true | "2021-05-04T00:00:00Z" | null | null | null | null | null | "https://www.baidu.com" | "222222@qq.com" | null | 3 | null | null | null | "0005" | null
	// 4 | "b" | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 3 | "222" | true | "2021-05-12T00:00:00Z" | "155697" | null | null | ["376384"] | ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | "https://www.google.com" | "12345678@qq.com" | 3600 | 3 | null | null | null | "0002" | null
}

func Example_where_float_13() {
	run("SELECT sum_float32 FROM tb_name WHERE sum_float32 IN (2, 3);")
	// Unordered output:
	// 2
	// 3
	// 3
}

func Example_where_float_float_13() {
	run("SELECT sum_float32 FROM tb_name WHERE sum_float32 IN (2.0, 3.0);")
	// Unordered output:
	// 2
	// 3
	// 3
}

func Example_where_list_text_1() {
	run("SELECT id, list_text FROM tb_name WHERE list_text = ['111', '222'];")
	// Unordered output:
	// "444" | ["111","222"]
}

func Example_where_list_float_1() {
	run("SELECT id, list_float FROM tb_name WHERE list_float = [111.1, 222.2];")
	// Unordered output:
	// "111" | [111.1,222.2]
}

func Example_where_list_int_1() {
	run("SELECT id, list_int FROM tb_name WHERE list_int = [111, 222];")
	// Unordered output:
	// "111" | [111,222]
}

func Example_where_list_time_1() {
	run("SELECT id, list_time FROM tb_name WHERE list_time = ['2023-12-07 17:46:34', '2025-10-07 11:00:01'];")
	// Unordered output:
	// "444" | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"]
}

func Example_where_list_bool_1() {
	run("SELECT id, list_bool FROM tb_name WHERE list_bool = [true, false];")
	// Unordered output:
	// "444" | [true,false]
}

func Example_where_list_text_2() {
	run("SELECT id, list_text FROM tb_name WHERE list_text != ['111', '222'];")
	// Unordered output:
	// "555" | ["333"]
	// "111" | null
	// "222" | ["111"]
	// "333" | null
	// null | null
}

func Example_where_list_3() {
	run("SELECT id, list_text FROM tb_name WHERE list_text > ['111', '222'];")
	// Unordered output:
	// "555" | ["333"]
}

func Example_where_list_4() {
	run("SELECT id, list_text FROM tb_name WHERE list_text < ['111', '222'];")
	// Unordered output:
	// "222" | ["111"]
}

func Example_where_list_5() {
	run("SELECT id, list_text FROM tb_name WHERE list_text >= ['111', '222'];")
	// Unordered output:
	// "444" | ["111","222"]
	// "555" | ["333"]
}

func Example_where_list_6() {
	run("SELECT id, list_text FROM tb_name WHERE list_text <= ['111', '222'];")
	// Unordered output:
	// "444" | ["111","222"]
	// "222" | ["111"]
}

func Example_where_list_text_7() {
	run("SELECT id, list_text FROM tb_name WHERE list_text IS NULL;")
	// Unordered output:
	// "111" | null
	// "333" | null
	// null | null
}

func Example_where_list_float_7() {
	run("SELECT id, list_float FROM tb_name WHERE list_float IS NULL;")
	// Unordered output:
	// "222" | null
	// "333" | null
	// null | null
}

func Example_where_list_int_7() {
	run("SELECT id, list_int FROM tb_name WHERE list_int IS NULL;")
	// Unordered output:
	// "222" | null
	// "333" | null
	// null | null
}

func Example_where_list_time_7() {
	run("SELECT id, list_time FROM tb_name WHERE list_time IS NULL;")
	// Unordered output:
	// "111" | null
	// "222" | null
	// "333" | null
	// null | null
}

func Example_where_list_bool_7() {
	run("SELECT id, list_bool FROM tb_name WHERE list_bool IS NULL;")
	// Unordered output:
	// "333" | null
	// null | null
}

func Example_where_list_8() {
	run("SELECT id, list_text FROM tb_name WHERE list_text IS NOT NULL;")
	// Unordered output:
	// "444" | ["111","222"]
	// "555" | ["333"]
	// "222" | ["111"]
}

func Example_where_list_text_9() {
	run("SELECT id, list_text FROM tb_name WHERE list_text HAS ANY OF ('111','222');")
	// Unordered output:
	// "444" | ["111","222"]
	// "222" | ["111"]
}

func Example_where_list_float_9() {
	run("SELECT id, list_float FROM tb_name WHERE list_float HAS ANY OF (111.1,222.2);")
	// Unordered output:
	// "444" | [111.1,222.2,345.678,555]
	// "111" | [111.1,222.2]
}

func Example_where_list_int_9() {
	run("SELECT id, list_int FROM tb_name WHERE list_int HAS ANY OF (111,222);")
	// Unordered output:
	// "444" | [111,222,333]
	// "111" | [111,222]
}

func Example_where_list_time_9() {
	run("SELECT id, list_time FROM tb_name WHERE list_time HAS ANY OF ('2023-12-07 17:46:34','2025-10-07 11:00:01');")
	// Unordered output:
	// "444" | ["2023-12-07T17:46:34Z","2025-10-07T11:00:01Z"]
}

func Example_where_list_bool_9() {
	run("SELECT id, list_bool FROM tb_name WHERE list_bool HAS ANY OF (true,false);")
	// Unordered output:
	// "444" | [true,false]
	// "555" | [true]
	// "111" | [true]
	// "222" | [false]
}

func Example_where_list_10() {
	run("SELECT id, list_text FROM tb_name WHERE list_text HAS ALL OF ('111','222');")
	// Unordered output:
	// "444" | ["111","222"]
}

func Example_where_list_11() {
	run("SELECT id, list_text FROM tb_name WHERE list_text HAS NONE OF ('333','444');")
	// Unordered output:
	// "444" | ["111","222"]
	// "111" | null
	// "222" | ["111"]
	// "333" | null
	// null | null
}

func Example_where_list_12() {
	run("SELECT id, list_text FROM tb_name WHERE list_text IS EXACTLY ('111');")
	// Unordered output:
	// "222" | ["111"]
}

func Example_where_list_13() {
	run("SELECT id, list_int FROM tb_name WHERE list_int IS EXACTLY (222, 111);")
	// Unordered output:
	// "111" | [111,222]
}

func Example_where_list_14() {
	run("SELECT id, list_int FROM tb_name WHERE list_int IS EXACTLY (111, 222);")
	// Unordered output:
	// "111" | [111,222]
}

func Example_distinct_1() {
	run("SELECT DISTINCT * FROM tb;")
	// Unordered output:
	// 1 | "a" | "PTWVbJU5QuKbuExroCscLQ" | "111" | 1 | ["260574","367038"] | "2021-05-25T10:30:00Z" | 111.1
	// 2 | "b" | "ScvauIjZTp2DExQdQV4EAw" | "222" | 1 | ["110234","633493"] | "2021-05-26T10:00:00Z" | 222.2
	// 3 | "c" | "LrBys4mDTA-WT4GAMUJJnA" | "333" | 2 | ["260574","367038"] | "2021-05-26T08:30:00Z" | 333
	// 4 | "d" | "RQSKRydKTlKVZ7NXkzK0Gg" | "444" | 2 | ["110234","633493"] | "2021-05-26T11:30:00Z" | 444.1
	// 5 | "e" | "BWjw4_q9RRCAZAzynqgFlA" | "555" | 3 | ["260574","367038"] | "2021-05-26T12:00:00Z" | null
}

func Example_distinct_2() {
	run("SELECT DISTINCT sum FROM tb_name;")
	// Unordered output:
	// 1
	// 2
	// 3
	// 4
	// null
}

func Example_distinct_3() {
	run("SELECT DISTINCT sum + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 5
	// null
}

func Example_distinct_4() {
	run("SELECT DISTINCT count(sum) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_distinct_int_1() {
	run("SELECT DISTINCT sum_int FROM tb_name;")
	// Unordered output:
	// 1
	// 2
	// 3
	// 4
	// null
}

func Example_distinct_int_2() {
	run("SELECT DISTINCT sum_int + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 5
	// null
}

func Example_distinct_int_3() {
	run("SELECT DISTINCT count(sum_int) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_distinct_float_1() {
	run("SELECT DISTINCT sum_float32 FROM tb_name;")
	// Unordered output:
	// 1
	// 2
	// 3
	// 4
	// null
}

func Example_distinct_float_2() {
	run("SELECT DISTINCT sum_float32 + 1 FROM tb_name;")
	// Unordered output:
	// 3
	// 4
	// 2
	// 5
	// null
}

func Example_distinct_float_3() {
	run("SELECT DISTINCT count(sum_float32) FROM tb_name;")
	// Unordered output:
	// 5
}

func Example_group_by_1() {
	run("SELECT sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null
	// 1
	// 2
	// 3
	// 4
}

func Example_group_by_2() {
	run("SELECT sum, name FROM tb_name GROUP BY sum, name;")
	// Unordered output:
	// null | null
	// 1 | "a"
	// 2 | "d"
	// 3 | "b"
	// 3 | "e"
	// 4 | "c"
}

func Example_group_by_3() {
	run("SELECT MAX(sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_4() {
	run("SELECT MAX(DISTINCT sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_5() {
	run("SELECT MAX(name), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "e" | 3
	// "c" | 4
}

func Example_group_by_6() {
	run("SELECT MIN(name), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_7() {
	run("SELECT MIN(DISTINCT name), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_8() {
	run("SELECT COUNT(sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_9() {
	run("SELECT COUNT(DISTINCT sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 1 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_10() {
	run("SELECT COUNT(*), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 1 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_11() {
	run("SELECT COUNT(DISTINCT sum, name), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_12() {
	run("SELECT SUM(sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 6 | 3
	// 4 | 4
}

func Example_group_by_13() {
	run("SELECT SUM(DISTINCT sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_14() {
	run("SELECT AVG(sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_15() {
	run("SELECT AVG(DISTINCT sum), sum FROM tb_name GROUP BY sum;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_16() {
	run("SELECT startofweek(`date`), count(`date`) FROM tb_name group by startofweek(`date`);")
	// Unordered output:
	// null | 0
	// "2021-04-25T00:00:00Z" | 1
	// "2021-05-02T00:00:00Z" | 2
	// "2021-05-09T00:00:00Z" | 2
}

func Example_group_by_17() {
	run("SELECT concatenate(year(`date`), '-', month(`date`)), count(`date`) FROM tb_name group by concatenate(year(`date`), '-', month(`date`));")
	// Unordered output:
	// null | 0
	// "2021-4" | 1
	// "2021-5" | 4
}

func Example_group_by_18() {
	run("SELECT concatenate(year(`date`), '-Q', quarter(`date`)), count(`date`) FROM tb_name group by concatenate(year(`date`), '-Q', quarter(`date`));")
	// Unordered output:
	// null | 0
	// "2021-Q2" | 5
}

func Example_group_by_19() {
	run("SELECT year(`date`), count(`date`) FROM tb_name group by year(`date`);")
	// Unordered output:
	// null | 0
	// 2021 | 5
}

func Example_group_by_20() {
	run("SELECT startofweek(`date`,'monday'), count(`date`) FROM tb_name group by startofweek(`date`,'monday');")
	// Unordered output:
	// null | 0
	// "2021-04-26T00:00:00Z" | 1
	// "2021-05-03T00:00:00Z" | 2
	// "2021-05-10T00:00:00Z" | 2
}

func Example_group_by_21() {
	run("SELECT ISODATE(`date`), count(`date`) FROM tb_name group by ISODATE(`date`);")
	// Unordered output:
	// null | 0
	// "2021-04-28" | 1
	// "2021-05-04" | 1
	// "2021-05-05" | 1
	// "2021-05-12" | 1
	// "2021-05-13" | 1
}

func Example_group_by_22() {
	run("SELECT ISOMONTH(`date`), count(`date`) FROM tb_name group by ISOMONTH(`date`);")
	// Unordered output:
	// null | 0
	// "2021-04" | 1
	// "2021-05" | 4
}

func Example_group_by_23() {
	run("SELECT sum,count(ISOMonth(`date`)) FROM tb_name group by sum;")
	// Unordered output:
	// null | 0
	// 1 | 1
	// 2 | 1
	// 3 | 2
	// 4 | 1
}

func Example_group_by_24() {
	run("SELECT sum,max(ISOMonth(`date`)) FROM tb_name group by sum;")
	// Unordered output:
	// null | null
	// 1 | "2021-04"
	// 2 | "2021-05"
	// 3 | "2021-05"
	// 4 | "2021-05"
}

func Example_group_by_31() {
	run("SELECT ISOMONTH(`date`) AS mon, count(*) FROM tb_name GROUP BY mon HAVING mon = '2021-05';")
	// Unordered output:
	// "2021-05" | 4
}

func Example_group_by_int_1() {
	run("SELECT sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null
	// 1
	// 2
	// 3
	// 4
}

func Example_group_by_int_2() {
	run("SELECT sum_int, name FROM tb_name GROUP BY sum_int, name;")
	// Unordered output:
	// null | null
	// 1 | "a"
	// 2 | "d"
	// 3 | "b"
	// 3 | "e"
	// 4 | "c"
}

func Example_group_by_int_3() {
	run("SELECT MAX(sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_int_4() {
	run("SELECT MAX(DISTINCT sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_int_5() {
	run("SELECT MAX(name), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "e" | 3
	// "c" | 4
}

func Example_group_by_int_6() {
	run("SELECT MIN(name), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_int_7() {
	run("SELECT MIN(DISTINCT name), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_int_8() {
	run("SELECT COUNT(sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_int_9() {
	run("SELECT COUNT(DISTINCT sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 1 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_int_10() {
	run("SELECT COUNT(*), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 1 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_int_11() {
	run("SELECT COUNT(DISTINCT sum_int, name), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_int_12() {
	run("SELECT SUM(sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 6 | 3
	// 4 | 4
}

func Example_group_by_int_13() {
	run("SELECT SUM(DISTINCT sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_int_14() {
	run("SELECT AVG(sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_int_15() {
	run("SELECT AVG(DISTINCT sum_int), sum_int FROM tb_name GROUP BY sum_int;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_int_16() {
	run("SELECT sum_int,count(ISOMonth(`date`)) FROM tb_name group by sum_int;")
	// Unordered output:
	// null | 0
	// 1 | 1
	// 2 | 1
	// 3 | 2
	// 4 | 1
}

func Example_group_by_int_17() {
	run("SELECT sum_int,max(ISOMonth(`date`)) FROM tb_name group by sum_int;")
	// Unordered output:
	// null | null
	// 1 | "2021-04"
	// 2 | "2021-05"
	// 3 | "2021-05"
	// 4 | "2021-05"
}

func Example_group_by_float_1() {
	run("SELECT sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null
	// 1
	// 2
	// 3
	// 4
}

func Example_group_by_float_2() {
	run("SELECT sum_float32, name FROM tb_name GROUP BY sum_float32, name;")
	// Unordered output:
	// null | null
	// 1 | "a"
	// 2 | "d"
	// 3 | "b"
	// 3 | "e"
	// 4 | "c"
}

func Example_group_by_float_3() {
	run("SELECT MAX(sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_float_4() {
	run("SELECT MAX(DISTINCT sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_float_5() {
	run("SELECT MAX(name), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "e" | 3
	// "c" | 4
}

func Example_group_by_float_6() {
	run("SELECT MIN(name), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_float_7() {
	run("SELECT MIN(DISTINCT name), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// "a" | 1
	// "d" | 2
	// "b" | 3
	// "c" | 4
}

func Example_group_by_float_8() {
	run("SELECT COUNT(sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_float_9() {
	run("SELECT COUNT(DISTINCT sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 1 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_float_10() {
	run("SELECT COUNT(*), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 1 | null
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
}

func Example_group_by_float_11() {
	run("SELECT COUNT(DISTINCT sum_float32, name), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 1 | 1
	// 1 | 2
	// 2 | 3
	// 1 | 4
	// 0 | null
}

func Example_group_by_float_12() {
	run("SELECT SUM(sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 6 | 3
	// 4 | 4
}

func Example_group_by_float_13() {
	run("SELECT SUM(DISTINCT sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// 0 | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_float_14() {
	run("SELECT AVG(sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_float_15() {
	run("SELECT AVG(DISTINCT sum_float32), sum_float32 FROM tb_name GROUP BY sum_float32;")
	// Unordered output:
	// null | null
	// 1 | 1
	// 2 | 2
	// 3 | 3
	// 4 | 4
}

func Example_group_by_float_16() {
	run("SELECT sum_float32,count(ISOMonth(`date`)) FROM tb_name group by sum_float32;")
	// Unordered output:
	// null | 0
	// 1 | 1
	// 2 | 1
	// 3 | 2
	// 4 | 1
}

func Example_group_by_float_17() {
	run("SELECT sum_float32,max(ISOMonth(`date`)) FROM tb_name group by sum_float32;")
	// Unordered output:
	// null | null
	// 1 | "2021-04"
	// 2 | "2021-05"
	// 3 | "2021-05"
	// 4 | "2021-05"
}

func Example_having_1() {
	run("SELECT sum FROM tb_name GROUP BY sum HAVING sum > 2;")
	// Unordered output:
	// 3
	// 4
}

func Example_having_2() {
	run("SELECT abs(`sum`) FROM tb_name GROUP BY abs(`sum`) HAVING abs(`sum`) > 2;")
	// Unordered output:
	// 3
	// 4
}

func Example_having_3() {
	run("SELECT name FROM tb_name GROUP BY name HAVING min(sum) < 3;")
	// Unordered output:
	// "a"
	// "d"
}

func Example_having_4() {
	run("SELECT count(*) FROM tb_name HAVING max(sum) > 3;")
	// Unordered output:
	// 6
}

func Example_having_5() {
	run("SELECT count(*) FROM tb_name HAVING min(sum) > 3;")
	// Unordered output:
}

func Example_having_6() {
	run("SELECT sum, count(*) AS count FROM tb_name GROUP BY sum HAVING count(*) > 1;")
	// Unordered output:
	// 3 | 2
}

func Example_having_int_1() {
	run("SELECT sum_int FROM tb_name GROUP BY sum_int HAVING sum_int > 2;")
	// Unordered output:
	// 3
	// 4
}

func Example_having_int_2() {
	run("SELECT name FROM tb_name GROUP BY name HAVING min(sum_int) < 3;")
	// Unordered output:
	// "a"
	// "d"
}

func Example_having_int_3() {
	run("SELECT count(*) FROM tb_name HAVING max(sum_int) > 3;")
	// Unordered output:
	// 6
}

func Example_having_int_4() {
	run("SELECT count(*) FROM tb_name HAVING min(sum_int) > 3;")
	// Unordered output:
}

func Example_having_int_5() {
	run("SELECT sum_int, count(*) AS count FROM tb_name GROUP BY sum_int HAVING count(*) > 1;")
	// Unordered output:
	// 3 | 2
}

func Example_having_float_1() {
	run("SELECT sum_float32 FROM tb_name GROUP BY sum_float32 HAVING sum_float32 > 2;")
	// Unordered output:
	// 3
	// 4
}

func Example_having_float_2() {
	run("SELECT name FROM tb_name GROUP BY name HAVING min(sum_float32) < 3;")
	// Unordered output:
	// "a"
	// "d"
}

func Example_having_float_3() {
	run("SELECT count(*) FROM tb_name HAVING max(sum_float32) > 3;")
	// Unordered output:
	// 6
}

func Example_having_float_4() {
	run("SELECT count(*) FROM tb_name HAVING min(sum_float32) > 3;")
	// Unordered output:
}

func Example_having_float_5() {
	run("SELECT sum_float32, count(*) AS count FROM tb_name GROUP BY sum_float32 HAVING count(*) > 1;")
	// Unordered output:
	// 3 | 2
}

func Example_order_by_1() {
	run("SELECT sum FROM tb_name ORDER BY sum;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_2() {
	run("SELECT sum FROM tb_name ORDER BY sum DESC;")
	// Output:
	// 4
	// 3
	// 3
	// 2
	// 1
	// null
}

func Example_order_by_3() {
	run("SELECT sum FROM tb_name ORDER BY sum ASC;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_4() {
	run("SELECT id, sum FROM tb_name ORDER BY sum DESC, id;")
	// Output:
	// "333" | 4
	// "222" | 3
	// "555" | 3
	// "444" | 2
	// "111" | 1
	// null | null
}

func Example_order_by_5() {
	run("SELECT id FROM tb_name ORDER BY id DESC LIMIT 2;")
	// Output:
	// "555"
	// "444"
}

func Example_order_by_6() {
	run("SELECT id FROM tb_name ORDER BY id DESC LIMIT 1 OFFSET 0;")
	// Output:
	// "555"
}

func Example_order_by_7() {
	run("SELECT id FROM tb_name ORDER BY id DESC LIMIT 2 OFFSET 1;")
	// Output:
	// "444"
	// "333"
}

func Example_order_by_8() {
	run("SELECT id FROM tb_name ORDER BY id LIMIT 4 OFFSET 4;")
	// Output:
	// "444"
	// "555"
}

func Example_order_by_9() {
	run("SELECT MAX(name), sum FROM tb_name GROUP BY sum ORDER BY MAX(name);")
	// Output:
	// null | null
	// "a" | 1
	// "c" | 4
	// "d" | 2
	// "e" | 3
}

func Example_order_by_10() {
	run("SELECT MAX(name), sum FROM tb_name GROUP BY sum ORDER BY MAX(name) DESC;")
	// Output:
	// "e" | 3
	// "d" | 2
	// "c" | 4
	// "a" | 1
	// null | null
}

func Example_order_by_11() {
	run("SELECT startofweek(`date`) FROM tb_name ORDER BY startofweek(`date`) DESC;")
	// Output:
	// "2021-05-09T00:00:00Z"
	// "2021-05-09T00:00:00Z"
	// "2021-05-02T00:00:00Z"
	// "2021-05-02T00:00:00Z"
	// "2021-04-25T00:00:00Z"
	// null
}

func Example_order_by_12() {
	run("SELECT multiple, name FROM tb_name ORDER BY multiple, name")
	// Output:
	// null | null
	// null | "e"
	// ["376384"] | "b"
	// ["376384","462663"] | "a"
	// ["462663"] | "c"
	// ["462663"] | "d"
}

func Example_order_by_13() {
	run("SELECT multiple, name FROM tb_name ORDER BY multiple DESC, name")
	// Output:
	// ["462663"] | "c"
	// ["462663"] | "d"
	// ["376384","462663"] | "a"
	// ["376384"] | "b"
	// null | null
	// null | "e"
}

func Example_order_by_14() {
	run("SELECT multiple, name FROM tb_name ORDER BY multiple, name DESC")
	// Output:
	// null | "e"
	// null | null
	// ["376384"] | "b"
	// ["376384","462663"] | "a"
	// ["462663"] | "d"
	// ["462663"] | "c"
}

func Example_order_by_int_1() {
	run("SELECT sum_int FROM tb_name ORDER BY sum_int;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_int_2() {
	run("SELECT sum_int FROM tb_name ORDER BY sum_int DESC;")
	// Output:
	// 4
	// 3
	// 3
	// 2
	// 1
	// null
}

func Example_order_by_int_3() {
	run("SELECT sum_int FROM tb_name ORDER BY sum_int ASC;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_int_4() {
	run("SELECT id, sum_int FROM tb_name ORDER BY sum_int DESC, id;")
	// Output:
	// "333" | 4
	// "222" | 3
	// "555" | 3
	// "444" | 2
	// "111" | 1
	// null | null
}

func Example_order_by_int_5() {
	run("SELECT MAX(name), sum_int FROM tb_name GROUP BY sum_int ORDER BY MAX(name);")
	// Output:
	// null | null
	// "a" | 1
	// "c" | 4
	// "d" | 2
	// "e" | 3
}

func Example_order_by_int_6() {
	run("SELECT MAX(name), sum_int FROM tb_name GROUP BY sum_int ORDER BY MAX(name) DESC;")
	// Output:
	// "e" | 3
	// "d" | 2
	// "c" | 4
	// "a" | 1
	// null | null
}

func Example_order_by_float_1() {
	run("SELECT sum_float32 FROM tb_name ORDER BY sum_float32;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_float_2() {
	run("SELECT sum_float32 FROM tb_name ORDER BY sum_float32 DESC;")
	// Output:
	// 4
	// 3
	// 3
	// 2
	// 1
	// null
}

func Example_order_by_float_3() {
	run("SELECT sum_float32 FROM tb_name ORDER BY sum_float32 ASC;")
	// Output:
	// null
	// 1
	// 2
	// 3
	// 3
	// 4
}

func Example_order_by_float_4() {
	run("SELECT id, sum_float32 FROM tb_name ORDER BY sum_float32 DESC, id;")
	// Output:
	// "333" | 4
	// "222" | 3
	// "555" | 3
	// "444" | 2
	// "111" | 1
	// null | null
}

func Example_order_by_flaot_5() {
	run("SELECT MAX(name), sum_float32 FROM tb_name GROUP BY sum_float32 ORDER BY MAX(name);")
	// Output:
	// null | null
	// "a" | 1
	// "c" | 4
	// "d" | 2
	// "e" | 3
}

func Example_order_by_float_6() {
	run("SELECT MAX(name), sum_float32 FROM tb_name GROUP BY sum_float32 ORDER BY MAX(name) DESC;")
	// Output:
	// "e" | 3
	// "d" | 2
	// "c" | 4
	// "a" | 1
	// null | null
}

func Example_join_1() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size")
	runLoopJoin("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size")
	runMergeJoin("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size")
	runHashJoin("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_2() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size AND tb_name.sum > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_3() {
	run("SELECT tb_name.sum, count(*) FROM tb_name, tb WHERE tb_name.sum = tb.size GROUP BY tb_name.sum")
	// Unordered output:
	// 1 | 2
	// 2 | 2
	// 3 | 2
}

func Example_join_4() {
	run("SELECT tb_name.sum FROM tb_name, tb WHERE tb_name.sum = tb.size ORDER BY tb_name.sum")
	// Output:
	// 1
	// 1
	// 2
	// 2
	// 3
	// 3
}

func Example_join_5() {
	run("SELECT tb_name.list_float, tb.float, tb_name.sum FROM tb_name, tb WHERE tb.float in tb_name.list_float")
	// Unordered output:
	// [111.1,222.2,345.678,555] | 111.1 | 2
	// [111.1,222.2,345.678,555] | 222.2 | 2
	// [333,1] | 333 | 3
	// [111.1,222.2] | 111.1 | 1
	// [111.1,222.2] | 222.2 | 1
}

func Example_join_6() {
	run("SELECT tb_name.list_float, tb.float FROM tb_name, tb WHERE tb.float in tb_name.list_float AND tb_name.sum > 2")
	// Unordered output:
	// [333,1] | 333
}

func Example_join_7() {
	run("SELECT tb.float, count(*) FROM tb_name, tb WHERE tb.float in tb_name.list_float GROUP BY tb.float")
	// Unordered output:
	// 111.1 | 2
	// 222.2 | 2
	// 333 | 1
}

func Example_join_8() {
	run("SELECT tb_name.list_float, tb.float FROM tb_name, tb WHERE tb.float in tb_name.list_float ORDER BY tb.float")
	// Output:
	// [111.1,222.2,345.678,555] | 111.1
	// [111.1,222.2] | 111.1
	// [111.1,222.2,345.678,555] | 222.2
	// [111.1,222.2] | 222.2
	// [333,1] | 333
}

func Example_join_9() {
	run("SELECT tb_name.list_float, tb._pk FROM tb_name, tb WHERE tb._pk in tb_name.list_float")
	// Output:
	// [333,1] | 1
}

func Example_join_int_1() {
	run("SELECT tb_name.row_id, tb_name.sum_int, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum_int = tb.size")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_int_2() {
	run("SELECT tb_name.row_id, tb_name.sum_int, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum_int = tb.size AND tb_name.sum_int > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_int_3() {
	run("SELECT tb_name.sum_int, count(*) FROM tb_name, tb WHERE tb_name.sum_int = tb.size GROUP BY tb_name.sum_int")
	// Unordered output:
	// 1 | 2
	// 2 | 2
	// 3 | 2
}

func Example_join_int_4() {
	run("SELECT tb_name.sum_int FROM tb_name, tb WHERE tb_name.sum_int = tb.size ORDER BY tb_name.sum_int")
	// Output:
	// 1
	// 1
	// 2
	// 2
	// 3
	// 3
}

func Example_join_float_1() {
	run("SELECT tb_name.row_id, tb_name.sum_float32, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum_float32 = tb.size")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_float_2() {
	run("SELECT tb_name.row_id, tb_name.sum_float32, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum_float32 = tb.size AND tb_name.sum_float32 > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_join_float_3() {
	run("SELECT tb_name.sum_float32, count(*) FROM tb_name, tb WHERE tb_name.sum_float32 = tb.size GROUP BY tb_name.sum_float32")
	// Unordered output:
	// 1 | 2
	// 2 | 2
	// 3 | 2
}

func Example_join_float_4() {
	run("SELECT tb_name.sum_float32 FROM tb_name, tb WHERE tb_name.sum_float32 = tb.size ORDER BY tb_name.sum_float32")
	// Output:
	// 1
	// 1
	// 2
	// 2
	// 3
	// 3
}

func Example_left_join_1() {
	run("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size")
	runLoopJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size")
	runMergeJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size")
	runHashJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size")
	// Unordered output:
	// 6 | "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 5 | "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// 6 | "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 5 | "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// 6 | "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 5 | "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// 6 | "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 5 | "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
}

func Example_left_join_2() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size AND tb.size > 2")
	// Unordered output:
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | null | null
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | null | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null
}

// Conditions in the ON clause of a LEFT JOIN only affect matchability
// against the right table. They do not eliminate rows from the left table.
// Therefore, rows with `tb_name.sum <= 2` are preserved with NULLs on the right side.
func Example_left_join_3() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size AND tb_name.sum > 2")
	// Unordered output:
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | null | null
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | null | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null
}

func Example_left_join_4() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size WHERE tb_name.sum > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null
}

func Example_left_join_5() {
	run("SELECT tb_name.sum, count(*) FROM tb_name left join tb on tb_name.sum = tb.size GROUP BY tb_name.sum")
	// Unordered output:
	// null | 1
	// 1 | 2
	// 2 | 2
	// 3 | 2
	// 4 | 1
}

func Example_left_join_6() {
	run("SELECT tb_name.sum FROM tb_name left join tb on tb_name.sum = tb.size ORDER BY tb_name.sum")
	// Output:
	// null
	// 1
	// 1
	// 2
	// 2
	// 3
	// 3
	// 4
}

func Example_left_join_7() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size left join formula_table1 c on c._pk = b._pk")
	runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size left join formula_table1 c on c._pk = b._pk")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size left join formula_table1 c on c._pk = b._pk")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size left join formula_table1 c on c._pk = b._pk")
	// Unordered output:
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
}

func Example_left_join_8() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runLoopJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runMergeJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runHashJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	// Unordered output:
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
}

func Example_left_join_9() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and a.sum > 2")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
}

func Example_left_join_10() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and b.size > 2")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
}

func Example_left_join_11() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk, c.age FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and c.age = 18")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2 | 18
}

func Example_left_join_12() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join (tb b left join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	// This query cannot be executed using only a loop join, because the inner table is an intermediate result set that does not have any indexes.
	//runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join (tb b left join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join (tb b left join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join (tb b left join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	// Unordered output:
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "WT6Ze2UtS1Wh-_UJ7QIHzz" | null | null | null | null
	// "WT6Ze2UtS1Wh-_UJ7QIHHg" | 4 | null | null | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
}

func Example_left_join_13() {
	run("SELECT a.list_float, a.sum,b.float FROM tb_name a left join tb b on b.float in a.list_float")
	// Unordered output:
	// [111.1,222.2,345.678,555] | 2 | 111.1
	// [111.1,222.2,345.678,555] | 2 | 222.2
	// [333,1] | 3 | 333
	// [111.1,222.2] | 1 | 111.1
	// [111.1,222.2] | 1 | 222.2
	// null | 3 | null
	// null | 4 | null
	// null | null | null
}

func Example_left_join_14() {
	run("SELECT a.list_float, a.sum,b.float FROM tb b left join tb_name a on b.float in a.list_float")
	// Unordered output:
	// [111.1,222.2,345.678,555] | 2 | 111.1
	// [111.1,222.2] | 1 | 111.1
	// [111.1,222.2,345.678,555] | 2 | 222.2
	// [111.1,222.2] | 1 | 222.2
	// [333,1] | 3 | 333
	// null | null | 444.1
	// null | null | null
}

func Example_inner_join_1() {
	run("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size")
	runLoopJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size")
	runMergeJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size")
	runHashJoin("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size")
	// Unordered output:
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_inner_join_2() {
	run("SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size")
	// Unordered output:
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1
	// 3 | "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | "ScvauIjZTp2DExQdQV4EAw" | 1
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | "LrBys4mDTA-WT4GAMUJJnA" | 2
	// 1 | "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2
	// 2 | "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// 4 | "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_inner_join_3() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size AND tb.size > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_inner_join_4() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size AND tb_name.sum > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_inner_join_5() {
	run("SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size WHERE tb_name.sum > 2")
	// Unordered output:
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3
}

func Example_inner_join_6() {
	run("SELECT tb_name.sum, count(*) FROM tb_name join tb on tb_name.sum = tb.size GROUP BY tb_name.sum")
	// Unordered output:
	// 1 | 2
	// 2 | 2
	// 3 | 2
}

func Example_inner_join_7() {
	run("SELECT tb_name.sum FROM tb_name inner join tb on tb_name.sum = tb.size ORDER BY tb_name.sum")
	// Output:
	// 1
	// 1
	// 2
	// 2
	// 3
	// 3
}

func Example_inner_join_8() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size inner join formula_table1 c on c._pk = b._pk")
	runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size inner join formula_table1 c on c._pk = b._pk")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size inner join formula_table1 c on c._pk = b._pk")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size inner join formula_table1 c on c._pk = b._pk")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
}

func Example_inner_join_9() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runLoopJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runMergeJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	runHashJoin("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	// Unordered output:
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
	// 1 | 2 | "LrBys4mDTA-WT4GAMUJJnA" | 2 | 1
	// 1 | 2 | "RQSKRydKTlKVZ7NXkzK0Gg" | 2 | 1
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
	// 3 | 1 | "PTWVbJU5QuKbuExroCscLQ" | 1 | 3
	// 3 | 1 | "ScvauIjZTp2DExQdQV4EAw" | 1 | 3
}

func Example_inner_join_10() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and a.sum > 2")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
}

func Example_inner_join_11() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and b.size > 2")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2
}

func Example_inner_join_12() {
	run("SELECT a._pk, a.sum, b.row_id, b.size, c._pk, c.age FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and c.age = 18")
	// Unordered output:
	// 2 | 3 | "BWjw4_q9RRCAZAzynqgFlA" | 3 | 2 | 18
}

func Example_inner_join_13() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join (tb b inner join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join (tb b inner join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join (tb b inner join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join (tb b inner join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
}

func Example_inner_join_14() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on b.size = a.sum left join formula_table1 c on c._pk = b._pk")
	runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on b.size = a.sum left join formula_table1 c on c._pk = b._pk")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on b.size = a.sum left join formula_table1 c on c._pk = b._pk")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on b.size = a.sum left join formula_table1 c on c._pk = b._pk")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 4 | 2 | null
	// "U5_7bzC6QSaSCdVA_x95WQ" | 3 | 5 | 3 | null
	// "awV3uGiDSHKFPVLi8PMIcA" | 3 | 5 | 3 | null
}

func Example_inner_join_15() {
	run("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on b.size = a.sum inner join formula_table1 c on c._pk = b._pk")
	runLoopJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on b.size = a.sum inner join formula_table1 c on c._pk = b._pk")
	runMergeJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on b.size = a.sum inner join formula_table1 c on c._pk = b._pk")
	runHashJoin("SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on b.size = a.sum inner join formula_table1 c on c._pk = b._pk")
	// Unordered output:
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 1 | 1 | 1
	// "RWuo2QFaSZeudFV-M2Sx_g" | 1 | 2 | 1 | 2
	// "RuPGfYmCQEa6foFIxvhthw" | 2 | 3 | 2 | 3
}

func Example_inner_join_16() {
	run("SELECT a.list_float, a.sum,b.float FROM tb_name a inner join tb b on b.float in a.list_float")
	// Unordered output:
	// [111.1,222.2,345.678,555] | 2 | 111.1
	// [111.1,222.2,345.678,555] | 2 | 222.2
	// [333,1] | 3 | 333
	// [111.1,222.2] | 1 | 111.1
	// [111.1,222.2] | 1 | 222.2
}

func Example_m_select() {
	runLarge("SELECT `multi` FROM explain_table_1 WHERE `multi` HAS ALL OF ('foo','bar','baz') LIMIT 1;")
	// Unordered Output:
	// ["foo","bar","baz"]
}

func Example_group_by_m_select() {
	runLarge("SELECT `multi` FROM explain_table_1 GROUP BY `multi` ORDER BY `multi` LIMIT 3;")
	// Output:
	// null
	// ["foo"]
	// ["bar"]
}

func Example_m_select2() {
	runLarge("SELECT `multi` FROM explain_table_1 WHERE `multi` HAS ALL OF ('foo','bar','baz') LIMIT 1;")
	// Unordered Output:
	// ["foo","bar","baz"]
}

func Example_group_by_m_select2() {
	runLarge("SELECT `multi` FROM explain_table_1  GROUP BY `multi` ORDER BY `multi` LIMIT 4;")
	// Output:
	// null
	// ["foo"]
	// ["bar"]
	// ["baz"]
}

func Example_name_m_select() {
	runLarge("SELECT `num`, `multi` FROM explain_table_1 WHERE `multi` is not null ORDER BY `num` LIMIT 3;")
	// Output:
	// 1.1492437782230218 | ["bar"]
	// 1.9088924611102847 | ["foo"]
	// 1.9362467878411735 | ["foo","bar"]
}

func Example_group_by_name_m_select() {
	// with partial sort index
	runLarge("SELECT `num`, `multi` FROM explain_table_1 GROUP BY `num`,`multi` HAVING `multi` is not null ORDER BY `num`,`multi` LIMIT 6;")
	// Output:
	// 1.1492437782230218 | ["bar"]
	// 1.9088924611102847 | ["foo"]
	// 1.9362467878411735 | ["foo"]
	// 1.9362467878411735 | ["bar"]
	// 2.0006393786257215 | ["foo"]
	// 2.0348590725818765 | ["bar"]
}

func Example_group_by_m_select_count() {
	runLarge("SELECT `multi`,COUNT(*) FROM explain_table_1 GROUP BY `multi` ORDER BY `multi`;")
	// Output:
	// null | 309
	// ["foo"] | 125
	// ["bar"] | 130
	// ["baz"] | 121
}

func Example_group_by_m_select_max() {
	runLarge("SELECT Max(`multi`) FROM explain_table_1 ;")
	// Output:
	// ["10403"]
}

func Example_group_by_m_select_min() {
	runLarge("SELECT Min(`multi`) FROM explain_table_1 ;")
	// Output:
	// ["10401"]
}

func Example_group_by_m_select_join() {
	runOnBase("basic", "SELECT tb_name.multiple, count(*), MAX(tb_name.sum), AVG(tb_name.sum) FROM tb_name, tb WHERE tb_name.sum = tb.size GROUP BY tb_name.multiple", optimizer.Flags{ConvertKeys: true})
	// Unordered output:
	// ["333"] | 3 | 3 | 1.6666666666666667
	// ["444"] | 4 | 2 | 1.5
	// null | 1 | 3 | 3
}

func Example_group_by_collaborator_count() {
	runConvertKeys("SELECT `contirbuter` ,COUNT(*) FROM tb_name GROUP BY `contirbuter`;")
	// Unordered Output:
	// ["dcd712a9f79042e5a2e1cddd526267ad@auth.local"] | 3
	// null | 3
}

type SQLError struct {
	sql string
	err string
}

func TestSQLError(t *testing.T) {
	items := []SQLError{
		{"SELECT * FROM tb_name WHERE sum1 > 100;", "no such column"},
		{"SELECT * FROM tb_name WHERE sum > 'bbb';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_int > 'bbb';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_float32 > 'bbb';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE address <> '' ORDER BY 1234;", "type mismatch"},
		{"SELECT * FROM tb_name WHERE address <> '' ORDER BY time DESC;", "type mismatch"},
		{"SELECT * FROM tb_name WHERE name LIKE 1234;", "only support string pattern for like clause"},
		{"SELECT .123 + 'aaa';", "type mismatch"},
		{"SELECT .123 - 'aaa';", "type mismatch"},
		{"SELECT .123 / 'aaa';", "type mismatch"},
		{"SELECT 128 & 'aaa';", "type mismatch"},
		{"SELECT 123 | 'aaa';", "type mismatch"},
		{"SELECT 123 << 'aaa';", "type mismatch"},
		{"SELECT 123 >> 'aaa';", "type mismatch"},
		{"SELECT ~'aaa';", "unary operation don't support non-integer numbers"},
		{"SELECT NOT 'aaa';", "invalid type for NOT expression"},
		{"SELECT 1 AND 2;", "logic operations don't support non-bool types"},
		{"SELECT 1 OR 2;", "logic operations don't support non-bool types"},
		{"SELECT * FROM missing_table;", "no such table"},
		{"SELECT a.* FROM tb_name;", "unknown table"},
		{"SELECT *;", "no tables used"},
		{"SELECT sum, name FROM tb_name GROUP BY sum;", "columns in group by should match columns in select"},
		{"SELECT sum, name FROM tb_name GROUP BY sum;", "columns in group by should match columns in select"},
		{"SELECT sum, * FROM tb_name GROUP BY sum;", "wildcard cannot be used in group by"},
		{"SELECT sum + 1 FROM tb_name GROUP BY sum;", "is not a column and should not appear in group by"},
		{"SELECT sum FROM tb_name GROUP BY sum + 1;", "is not a column and should not appear in group by"},
		{"SELECT sum FROM tb_name GROUP BY sum, name;", "columns in group by should match columns in select"},
		{"SELECT * FROM tb_name ORDER BY sum + 1;", "is not a column or aggregate function,it should not appear in order by"},
		{"SELECT * FROM tb_name WHERE sum = '111';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE name AND id;", "logic operations don't support non-bool types"},
		{"SELECT * FROM tb_name WHERE name + '111';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE dname = 'bob';", "no such column"},
		{"SELECT * FROM tb_name WHERE table.name = 'bob';", "no such table"},
		{"SELECT * FROM tb_name WHERE sum LIKE '%11%';", "only support strings for like clause"},
		{"SELECT * FROM tb_name WHERE name LIKE 111;", "only support string pattern for like clause"},
		{"SELECT * FROM tb_name WHERE checkbox BETWEEN false AND true;", "only support number or time for between clause"},
		{"SELECT * FROM tb_name WHERE `date` BETWEEN 2013 AND 2014;", "failed to parse time string"},
		{"SELECT * FROM tb_name WHERE + name;", "unary operation don't support non-integer numbers"},
		{"SELECT * FROM tb_name WHERE + true;", "unary operation don't support non-integer numbers"},
		{"SELECT * FROM tb_name WHERE `date` > '2013';", "failed to parse time string"},
		{"SELECT sum FROM tb_name GROUP BY sum HAVING name = 'a';", "column \"cc9466ee-6286-4244-a01d-ea76851577b4.tb_name.name\" must appear in the GROUP BY clause or be used in an aggregate function"},
		{"SELECT count(*) FROM tb_name HAVING name = 'a';", "column \"cc9466ee-6286-4244-a01d-ea76851577b4.tb_name.name\" must appear in the GROUP BY clause or be used in an aggregate function"},
		{"SELECT len(id) AS sum FROM tb_name GROUP BY sum;", "column sum is ambiguous"},
		{"SELECT sum AS num FROM tb_name WHERE num > 0;", "no such column: num"},
		{"SELECT sum_int, name FROM tb_name GROUP BY sum_int;", "columns in group by should match columns in select"},
		{"SELECT sum_int, name FROM tb_name GROUP BY sum_int;", "columns in group by should match columns in select"},
		{"SELECT sum_int, * FROM tb_name GROUP BY sum_int;", "wildcard cannot be used in group by"},
		{"SELECT sum_int + 1 FROM tb_name GROUP BY sum_int;", "is not a column and should not appear in group by"},
		{"SELECT sum_int FROM tb_name GROUP BY sum_int + 1;", "is not a column and should not appear in group by"},
		{"SELECT sum_int FROM tb_name GROUP BY sum_int, name;", "columns in group by should match columns in select"},
		{"SELECT * FROM tb_name ORDER BY sum_int + 1;", "is not a column or aggregate function,it should not appear in order by"},
		{"SELECT * FROM tb_name WHERE sum_int = '111';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_int in (2, 3.0);", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_int LIKE '%11%';", "only support strings for like clause"},
		{"SELECT sum_float32, name FROM tb_name GROUP BY sum_float32;", "columns in group by should match columns in select"},
		{"SELECT sum_float32, name FROM tb_name GROUP BY sum_float32;", "columns in group by should match columns in select"},
		{"SELECT sum_float32, * FROM tb_name GROUP BY sum_float32;", "wildcard cannot be used in group by"},
		{"SELECT sum_float32 + 1 FROM tb_name GROUP BY sum_float32;", "is not a column and should not appear in group by"},
		{"SELECT sum_float32 FROM tb_name GROUP BY sum_float32 + 1;", "is not a column and should not appear in group by"},
		{"SELECT sum_float32 FROM tb_name GROUP BY sum_float32, name;", "columns in group by should match columns in select"},
		{"SELECT * FROM tb_name ORDER BY sum_float32 + 1;", "is not a column or aggregate function,it should not appear in order by"},
		{"SELECT * FROM tb_name WHERE sum_float32 = '111';", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_float32 in (2, 3.0);", "type mismatch"},
		{"SELECT * FROM tb_name WHERE sum_float32 LIKE '%11%';", "only support strings for like clause"},
	}

	for _, item := range items {
		_, _, err := execOnBase("basic", item.sql, nil, optimizer.Flags{})
		if err == nil {
			t.Errorf("%s: expected an error but got nil", item.sql)
		} else if !strings.Contains(err.Error(), item.err) {
			t.Errorf("%s: expected error to contain %v but got %v", item.sql, item.err, err)
		}
	}
}

func TestExplain_1(t *testing.T) {
	str := runExplains("large", "EXPLAIN SELECT * FROM explain_table_1;")
	if !strings.Contains(str, "Table Scan") {
		t.Errorf("expected Table Scan but got %v", str)
	}
}

func TestExplain_3(t *testing.T) {
	str := runExplains("large", "EXPLAIN SELECT * FROM explain_table_1 WHERE num > 10;")
	if !strings.Contains(str, "Table Scan") {
		t.Errorf("expected Table Scan but got %v", str)
	}
}

func TestExplain_6(t *testing.T) {
	str := runExplains("large", "EXPLAIN SELECT * FROM explain_table_1 WHERE num != 10;")
	if !strings.Contains(str, "Table Scan") {
		t.Errorf("expected Table Scan but got %v", str)
	}
}

func TestExplain_21(t *testing.T) {
	str := runExplains("large", "EXPLAIN SELECT * FROM explain_table_1 WHERE num < 10 OR num > 10;")
	if !strings.Contains(str, "Table Scan") {
		t.Errorf("expected Table Scan but got %v", str)
	}
}

func TestExplain_join_1(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_join_2(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name, tb WHERE tb_name.sum = tb.size AND tb_name.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_join_3(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum, count(*) FROM tb_name, tb WHERE tb_name.sum = tb.size GROUP BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_join_4(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum FROM tb_name, tb WHERE tb_name.sum = tb.size ORDER BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_1(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_2(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size AND tb.size > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_3(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size AND tb_name.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_4(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name left join tb on tb_name.sum = tb.size WHERE tb_name.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_5(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum, count(*) FROM tb_name left join tb on tb_name.sum = tb.size GROUP BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_6(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum FROM tb_name left join tb on tb_name.sum = tb.size ORDER BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_7(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size left join formula_table1 c on c._pk = b._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_8(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_9(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and a.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_10(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and b.size > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_11(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk, c.age FROM tb_name a left join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and c.age = 18")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_left_join_12(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a left join (tb b left join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_1(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_2(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name._pk, tb_name.row_id, tb_name.sum, tb._pk, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_3(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name inner join tb on tb_name.sum = tb.size AND tb.size > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_4(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size AND tb_name.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_5(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.row_id, tb_name.sum, tb.row_id, tb.size FROM tb_name join tb on tb_name.sum = tb.size WHERE tb_name.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_6(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum, count(*) FROM tb_name join tb on tb_name.sum = tb.size GROUP BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_7(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT tb_name.sum FROM tb_name inner join tb on tb_name.sum = tb.size ORDER BY tb_name.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_8(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size inner join formula_table1 c on c._pk = b._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
	if !strings.Contains(str, "Merge Join") {
		t.Errorf("expected Merge Join but got %v", str)
	}
}

func TestExplain_inner_join_9(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
	if !strings.Contains(str, "Merge Join") {
		t.Errorf("expected Merge Join but got %v", str)
	}
}

func TestExplain_inner_join_10(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and a.sum > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
	if !strings.Contains(str, "Merge Join") {
		t.Errorf("expected Merge Join but got %v", str)
	}
}

func TestExplain_inner_join_11(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and b.size > 2")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
	if !strings.Contains(str, "Merge Join") {
		t.Errorf("expected Merge Join but got %v", str)
	}
}

func TestExplain_inner_join_12(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a._pk, a.sum, b.row_id, b.size, c._pk, c.age FROM tb_name a inner join tb b on a.sum = b.size, formula_table1 c where c._pk = a._pk and c.age = 18")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_13(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join (tb b inner join formula_table1 c on c._pk = b._pk) on b.size = a.sum")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
	if !strings.Contains(str, "Merge Join") {
		t.Errorf("expected Merge Join but got %v", str)
	}
}

func TestExplain_inner_join_14(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk FROM tb_name a inner join tb b on b.size = a.sum left join formula_table1 c on c._pk = b._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_inner_join_15(t *testing.T) {
	str := runExplains("basic", "EXPLAIN SELECT a.row_id, a.sum, b._pk, b.size, c._pk from tb_name a left join tb b on b.size = a.sum inner join formula_table1 c on c._pk = b._pk")
	if !strings.Contains(str, "Hash Join") {
		t.Errorf("expected Hash Join but got %v", str)
	}
}

func TestExplain_pk_index_1(t *testing.T) {
	str := runExplains("basic", "EXPLAIN select a._pk from tb_name a where a._pk = 1")
	if !strings.Contains(str, "Index Scan on tb_name with _pk") {
		t.Errorf("expected Index Scan on tb_name with _pk but got %v", str)
	}
}

func Example_convert_1() {
	runConvertKeys("SELECT * FROM tb;")
	// Unordered output:
	// 1 | "a" | "PTWVbJU5QuKbuExroCscLQ" | "111" | 1 | ["222","111"] | "2021-05-25T10:30:00Z" | 111.1
	// 2 | "b" | "ScvauIjZTp2DExQdQV4EAw" | "222" | 1 | ["444","333"] | "2021-05-26T10:00:00Z" | 222.2
	// 3 | "c" | "LrBys4mDTA-WT4GAMUJJnA" | "333" | 2 | ["222","111"] | "2021-05-26T08:30:00Z" | 333
	// 4 | "d" | "RQSKRydKTlKVZ7NXkzK0Gg" | "444" | 2 | ["444","333"] | "2021-05-26T11:30:00Z" | 444.1
	// 5 | "e" | "BWjw4_q9RRCAZAzynqgFlA" | "555" | 3 | ["222","111"] | "2021-05-26T12:00:00Z" | null
}

func Example_convert_2() {
	runConvertKeys("SELECT single FROM tb_name WHERE single = '111';")
	// Unordered output:
	// "111"
	// "111"
	// "111"
}

func Example_convert_3() {
	runConvertKeys("SELECT DISTINCT * FROM tb;")
	// Unordered output:
	// 1 | "a" | "PTWVbJU5QuKbuExroCscLQ" | "111" | 1 | ["222","111"] | "2021-05-25T10:30:00Z" | 111.1
	// 2 | "b" | "ScvauIjZTp2DExQdQV4EAw" | "222" | 1 | ["444","333"] | "2021-05-26T10:00:00Z" | 222.2
	// 3 | "c" | "LrBys4mDTA-WT4GAMUJJnA" | "333" | 2 | ["222","111"] | "2021-05-26T08:30:00Z" | 333
	// 4 | "d" | "RQSKRydKTlKVZ7NXkzK0Gg" | "444" | 2 | ["444","333"] | "2021-05-26T11:30:00Z" | 444.1
	// 5 | "e" | "BWjw4_q9RRCAZAzynqgFlA" | "555" | 3 | ["222","111"] | "2021-05-26T12:00:00Z" | null
}

func Example_convert_4() {
	runConvertKeys("SELECT id FROM tb WHERE multi NOT IN ('333','444');")
	// Unordered output:
	// "111"
	// "333"
	// "555"
}

type ParametricQuery struct {
	SQL    string
	Params []interface{}
}

func NewParametricQuery(sql string, params ...interface{}) ParametricQuery {
	return ParametricQuery{SQL: sql, Params: params}
}

func TestQueryParameters(t *testing.T) {
	queries := []ParametricQuery{
		NewParametricQuery("SELECT * FROM tb_name WHERE checkbox = ?", true),
		NewParametricQuery("SELECT * FROM tb_name WHERE sum = ?", float64(1)),
		NewParametricQuery("SELECT * FROM tb_name WHERE sum_int = ?", int64(1)),
		NewParametricQuery("SELECT * FROM tb_name WHERE name = ?", "foo"),
		NewParametricQuery("SELECT * FROM tb_name WHERE multiple = ?", []interface{}{"333"}),

		NewParametricQuery("SELECT name FROM tb_name WHERE name = ? GROUP BY name HAVING count(*) > ?", "foo", float64(3)),
		NewParametricQuery("INSERT INTO tb_name (name) VALUES (?), (?)", "iesha", "wiley"),
		NewParametricQuery("REPLACE INTO tb_name (name) VALUES (?)", "iesha"),
		NewParametricQuery("UPDATE tb_name SET checkbox = ? WHERE name = ?", true, "iesha"),
		NewParametricQuery("DELETE FROM tb_name WHERE name = ? OR name = ?", "iesha", "wiley"),
	}
	for _, query := range queries {
		_, _, err := execOnBase("basic", query.SQL, query.Params, optimizer.Flags{})
		if err != nil {
			t.Fatalf("expected no error but got: %v", err)
		}
	}

	_, _, err := execOnBase("basic", "SELECT * FROM tb_name WHERE sum = ?", nil, optimizer.Flags{})
	if !strings.Contains(err.Error(), "not enough parameters") {
		t.Fatalf("expected not enough parameters error but got %v", err)
	}
	_, _, err = execOnBase("basic", "SELECT * FROM tb_name", []interface{}{"foo"}, optimizer.Flags{})
	if !strings.Contains(err.Error(), "too many parameters") {
		t.Fatalf("expected too many parameters error but got %v", err)
	}
}

// TestFormulaFunctionsInSQLSelect covers formula functions usable in SQL SELECT.
// DATETIMEFORMAT and ISOWEEKNUM are not registered in the SQL formulaMap, so
// they are only available through the formula calculator and are out of scope here.
func TestFormulaFunctionsInSQLSelect(t *testing.T) {
	const dateTimeLen = len("2006-01-02T15:04:05")
	jsonDateTime := func(raw []byte) string {
		s := strings.Trim(string(raw), `"`)
		if s == "null" || len(s) < dateTimeLen {
			return s
		}
		return s[:dateTimeLen]
	}

	t.Run("constants", func(t *testing.T) {
		sql := "SELECT " +
			"DATE(2020, 1, 1) AS f_date, " +
			"DATEADD('2022-06-24', 1, 'days') AS f_dateadd_day, " +
			"DATEADD('2022-06-24', 1, 'months') AS f_dateadd_month, " +
			"DATEADD('2022-06-24', 1, 'years') AS f_dateadd_year, " +
			"DATEDIF('2020-01-01', '2020-01-02', 'D') AS f_datedif, " +
			"DAY('2022-06-24') AS f_day, " +
			"DAYS('2019-05-17', '2019-11-18') AS f_days, " +
			"EOMONTH('2019-12-04', 3) AS f_eomonth, " +
			"HOUR('2019-11-18 14:18') AS f_hour, " +
			"HOURS('2020-05-17 13:14', '2020-05-17 15:14') AS f_hours, " +
			"MINUTE('2019-11-18 14:18') AS f_minute, " +
			"MONTH('2019-11-18') AS f_month, " +
			"MONTHS('2019-08-13', '2019-12-04') AS f_months, " +
			"NETWORKDAYS('2019-11-18', '2019-11-24') AS f_networkdays, " +
			"SECOND('2019-11-18 12:23:32') AS f_second, " +
			"WEEKDAY('2019-12-04') AS f_weekday, " +
			"WEEKNUM('2022-06-01') AS f_weeknum, " +
			"YEAR('2019-11-18') AS f_year " +
			"FROM tb_name LIMIT 1"
		rows, _, err := execOnBase("basic", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(rows))
		}
		expectedDates := map[string]string{
			"f_date":          "2020-01-01T00:00:00",
			"f_dateadd_day":   "2022-06-25T00:00:00",
			"f_dateadd_month": "2022-07-24T00:00:00",
			"f_dateadd_year":  "2023-06-24T00:00:00",
			"f_eomonth":       "2020-03-31T00:00:00",
		}
		for col, want := range expectedDates {
			if got := jsonDateTime(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
		expected := map[string]string{
			"f_datedif":     `1`,
			"f_day":         `24`,
			"f_days":        `185`,
			"f_hour":        `14`,
			"f_hours":       `2`,
			"f_minute":      `18`,
			"f_month":       `11`,
			"f_months":      `3`,
			"f_networkdays": `5`,
			"f_second":      `32`,
			"f_weekday":     `4`,
			"f_weeknum":     `23`,
			"f_year":        `2019`,
		}
		for col, want := range expected {
			if got := string(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
	})

	t.Run("math_text_logical_constants", func(t *testing.T) {
		sql := "SELECT " +
			"ABS(-3) AS f_abs, " +
			"ADD(1, 2) AS f_add, " +
			"CEILING(1.2) AS f_ceiling, " +
			"DIVIDE(7, 2) AS f_divide, " +
			"EQUAL(2, 2) AS f_equal, " +
			"EVEN(3) AS f_even, " +
			"FLOOR(1.8) AS f_floor, " +
			"GREATER(2, 1) AS f_greater, " +
			"GREATEREQ(2, 2) AS f_greatereq, " +
			"LESSTHAN(1, 2) AS f_lessthan, " +
			"LESSTHANEQ(2, 2) AS f_lessthaneq, " +
			"MOD(7, 4) AS f_mod, " +
			"MULTIPLY(2, 3) AS f_multiply, " +
			"POWER(2, 3) AS f_power, " +
			"ROUND(1.234, 2) AS f_round, " +
			"ROUNDDOWN(1.239, 2) AS f_rounddown, " +
			"ROUNDUP(1.231, 2) AS f_roundup, " +
			"SIGN(-5) AS f_sign, " +
			"SQRT(9) AS f_sqrt, " +
			"SUBTRACT(5, 2) AS f_subtract, " +
			"UNEQUAL(1, 2) AS f_unequal, " +
			"CONCATENATE('Sea', 'Table') AS f_concatenate, " +
			"EXACT('Sea', 'Sea') AS f_exact, " +
			"FIND('a', 'SeaTable') AS f_find, " +
			"LEN('SeaTable') AS f_len, " +
			"LEFT('SeaTable', 3) AS f_left, " +
			"LOWER('SeaTable') AS f_lower, " +
			"MID('SeaTable', 4, 5) AS f_mid, " +
			"REPLACE('SeaTable', 4, 5, 'Base') AS f_replace, " +
			"REPT('Go', 2) AS f_rept, " +
			"RIGHT('SeaTable', 5) AS f_right, " +
			"SEARCH('table', 'SeaTable') AS f_search, " +
			"SUBSTITUTE('foo bar foo', 'foo', 'sea') AS f_substitute, " +
			"TRIM('  SeaTable  ') AS f_trim, " +
			"UPPER('SeaTable') AS f_upper, " +
			"VALUE('12.5') AS f_value, " +
			"AND(EQUAL(1, 1), GREATER(2, 1)) AS f_and, " +
			"OR(EQUAL(1, 2), GREATER(2, 1)) AS f_or, " +
			"NOT(EQUAL(1, 2)) AS f_not, " +
			"IF(EQUAL(1, 1), 'yes', 'no') AS f_if, " +
			"IFS(EQUAL(1, 2), 'no', EQUAL(1, 1), 'yes') AS f_ifs, " +
			"XOR(EQUAL(1, 1), EQUAL(1, 2)) AS f_xor, " +
			"SWITCH('b', 'a', 1, 'b', 2, 0) AS f_switch " +
			"FROM tb_name LIMIT 1"
		rows, _, err := execOnBase("basic", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(rows))
		}
		expected := map[string]string{
			"f_abs":         `3`,
			"f_add":         `3`,
			"f_ceiling":     `2`,
			"f_divide":      `3.5`,
			"f_equal":       `true`,
			"f_even":        `4`,
			"f_floor":       `1`,
			"f_greater":     `true`,
			"f_greatereq":   `true`,
			"f_lessthan":    `true`,
			"f_lessthaneq":  `true`,
			"f_mod":         `3`,
			"f_multiply":    `6`,
			"f_power":       `8`,
			"f_round":       `1.23`,
			"f_rounddown":   `1.23`,
			"f_roundup":     `1.24`,
			"f_sign":        `-1`,
			"f_sqrt":        `3`,
			"f_subtract":    `3`,
			"f_unequal":     `true`,
			"f_concatenate": `"SeaTable"`,
			"f_exact":       `true`,
			"f_find":        `3`,
			"f_len":         `8`,
			"f_left":        `"Sea"`,
			"f_lower":       `"seatable"`,
			"f_mid":         `"Table"`,
			"f_replace":     `"SeaBase"`,
			"f_rept":        `"GoGo"`,
			"f_right":       `"Table"`,
			"f_search":      `4`,
			"f_substitute":  `"sea bar sea"`,
			"f_trim":        `"SeaTable"`,
			"f_upper":       `"SEATABLE"`,
			"f_value":       `12.5`,
			"f_and":         `true`,
			"f_or":          `true`,
			"f_not":         `true`,
			"f_if":          `"yes"`,
			"f_ifs":         `"yes"`,
			"f_xor":         `true`,
			"f_switch":      `2`,
		}
		for col, want := range expected {
			if got := string(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
	})

	// DATEADD on a date column, covering both the implicit day unit, an
	// explicit unit and the propagation of null rows.
	t.Run("dateadd_date_column", func(t *testing.T) {
		sql := "SELECT `date` AS src_date, " +
			"DATEADD(`date`, 10) AS same_date, " +
			"DATEADD(`date`, 10, 'days') AS added_date, " +
			"DATEADD('2022-06-24', 1, 'months') AS const_added " +
			"FROM tb_name"
		rows, _, err := execOnBase("basic", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		expected := map[string]int{
			`2021-05-05T00:00:00| 2021-05-05T00:00:00| 2021-05-15T00:00:00`: 1,
			`2021-05-04T00:00:00| 2021-05-04T00:00:00| 2021-05-14T00:00:00`: 1,
			`2021-04-28T00:00:00| 2021-04-28T00:00:00| 2021-05-08T00:00:00`: 1,
			`2021-05-12T00:00:00| 2021-05-12T00:00:00| 2021-05-22T00:00:00`: 1,
			`2021-05-13T00:00:00| 2021-05-13T00:00:00| 2021-05-23T00:00:00`: 1,
			`null| null| null`: 1,
		}
		constAdded := "2022-07-24T00:00:00"
		if len(rows) != len(expected) {
			t.Fatalf("expected %d rows, got %d", len(expected), len(rows))
		}
		for _, row := range rows {
			if got := jsonDateTime(row["const_added"]); got != constAdded {
				t.Fatalf("expected const_added %s, got %s", constAdded, got)
			}
			key := jsonDateTime(row["A7lo"]) + "| " + jsonDateTime(row["same_date"]) + "| " + jsonDateTime(row["added_date"])
			if expected[key] == 0 {
				t.Fatalf("unexpected formula result row: %s", key)
			}
			expected[key]--
		}
	})

	// Date-column input for the remaining date formulas. The row is pinned by
	// _id so the assertions are stable. The chosen row is 2021-05-05 (Wed).
	t.Run("date_column_formulas", func(t *testing.T) {
		sql := "SELECT " +
			"DAY(`date`) AS f_day, " +
			"DAYS('2021-05-01', `date`) AS f_days, " +
			"EOMONTH(`date`, 3) AS f_eomonth, " +
			"DATEDIF('2021-05-01', `date`, 'D') AS f_datedif, " +
			"MONTHS(`date`, '2022-06-01') AS f_months, " +
			"NETWORKDAYS(`date`, '2021-05-12') AS f_networkdays, " +
			"WEEKDAY(`date`) AS f_weekday, " +
			"WEEKNUM(`date`) AS f_weeknum, " +
			"MONTH(`date`) AS f_month, " +
			"YEAR(`date`) AS f_year " +
			"FROM tb_name WHERE row_id = 'RuPGfYmCQEa6foFIxvhthw'"
		rows, _, err := execOnBase("basic", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(rows))
		}
		expectedDates := map[string]string{
			"f_eomonth": "2021-08-31T00:00:00",
		}
		for col, want := range expectedDates {
			if got := jsonDateTime(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
		expected := map[string]string{
			"f_day":         `5`,
			"f_days":        `4`,
			"f_datedif":     `4`,
			"f_months":      `12`,
			"f_networkdays": `6`,
			"f_weekday":     `4`,
			"f_weeknum":     `19`,
			"f_month":       `5`,
			"f_year":        `2021`,
		}
		for col, want := range expected {
			if got := string(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
	})

	// Time-column input for sub-day formulas. tb.time has format
	// 'YYYY-MM-DD HH:mm', the pinned row is 2021-05-25 10:30.
	t.Run("time_column_formulas", func(t *testing.T) {
		sql := "SELECT " +
			"HOUR(`time`) AS f_hour, " +
			"HOURS(`time`, '2021-05-25 12:30') AS f_hours, " +
			"MINUTE(`time`) AS f_minute, " +
			"SECOND(`time`) AS f_second " +
			"FROM tb WHERE row_id = 'PTWVbJU5QuKbuExroCscLQ'"
		rows, _, err := execOnBase("basic", sql, nil, optimizer.Flags{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(rows))
		}
		expected := map[string]string{
			"f_hour":   `10`,
			"f_hours":  `2`,
			"f_minute": `30`,
			"f_second": `0`,
		}
		for col, want := range expected {
			if got := string(rows[0][col]); got != want {
				t.Errorf("%s: want %s, got %s", col, want, got)
			}
		}
	})
}

func TestAutoLinkQueries(t *testing.T) {
	const namesA = `[{"_pk":1,"display_value":"alpha"},{"_pk":2,"display_value":"replica"}]`
	const namesB = `[{"_pk":3,"display_value":"beta"}]`
	const numbersA = `[{"_pk":1,"display_value":10},{"_pk":2,"display_value":20}]`

	for _, test := range []struct {
		name string
		sql  string
		want string
	}{
		{"single", "SELECT linked_names AS links FROM auto_link_source ORDER BY _pk",
			`[{"links":` + namesA + `},{"links":` + namesB + `},{"links":[]}]`},
		{"multi_column_and", "SELECT name, linked_by_code_and_number AS links FROM auto_link_source ORDER BY _pk",
			`[{"name":"first","links":[{"_pk":1,"display_value":"alpha"}]},{"name":"second","links":` + namesB + `},{"name":"unmatched","links":[]}]`},
		{"multiple_with_regular_columns", "SELECT name, code, linked_names AS links, linked_numbers AS numbers FROM auto_link_source WHERE _pk = 1",
			`[{"name":"first","code":"a","links":` + namesA + `,"numbers":` + numbersA + `}]`},
		{"filter_any", "SELECT name FROM auto_link_source WHERE linked_names HAS ANY OF ('alpha','beta') ORDER BY _pk",
			`[{"name":"first"},{"name":"second"}]`},
		{"filter_all_with_projection", "SELECT linked_names AS links FROM auto_link_source WHERE linked_numbers HAS ALL OF (10,20)",
			`[{"links":` + namesA + `}]`},
		{"filter_none", "SELECT name FROM auto_link_source WHERE linked_names HAS NONE OF ('alpha','replica') ORDER BY _pk",
			`[{"name":"second"},{"name":"unmatched"}]`},
		{"filter_exactly", "SELECT name FROM auto_link_source WHERE linked_names IS EXACTLY ('alpha','replica') ORDER BY _pk",
			`[{"name":"first"}]`},
		{"filter_empty", "SELECT name FROM auto_link_source WHERE linked_names IS NULL",
			`[{"name":"unmatched"}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			rows, _, err := execOnBase("basic", test.sql, nil, optimizer.Flags{ConvertKeys: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := sonic.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			var actual, expected any
			if err := sonic.Unmarshal(got, &actual); err != nil {
				t.Fatal(err)
			}
			if err := sonic.UnmarshalString(test.want, &expected); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(actual, expected) {
				t.Fatalf("query: %s\nwant: %s\ngot: %s", test.sql, test.want, got)
			}
		})
	}

	// Both sides have auto-links and the inner table has a different _pk.
	// Exercise the index-read path as well as the scan-based hash-join path.
	for _, loopJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("join_both_tables_loop=%v", loopJoin), func(t *testing.T) {
			rows, metadata, err := execOnBase("basic", "SELECT s.name, s.linked_names, t.name, t.linked_sources FROM auto_link_source s LEFT JOIN auto_link_target t ON s.code = t.code ORDER BY s._pk, t._pk", nil,
				optimizer.Flags{OnlyLoopJoin: loopJoin, OnlyHashJoin: !loopJoin})
			if err != nil {
				t.Fatal(err)
			}
			want := [][]string{
				{`"first"`, namesA, `"alpha"`, `[{"_pk":1,"display_value":"first"}]`},
				{`"first"`, namesA, `"replica"`, `[{"_pk":1,"display_value":"first"}]`},
				{`"second"`, namesB, `"beta"`, `[{"_pk":2,"display_value":"second"}]`},
				{`"unmatched"`, `[]`, `null`, `null`},
			}
			if len(rows) != len(want) {
				t.Fatalf("want %d rows, got %d", len(want), len(rows))
			}
			for i, row := range rows {
				for j, column := range metadata.Columns {
					if got := string(row[column.ID]); got != want[i][j] {
						t.Errorf("row %d column %s: want %s, got %s", i, column.Name, want[i][j], got)
					}
				}
			}
		})
	}
}

func TestLinkFormulaQueries(t *testing.T) {
	base, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	source, err := base.GetTableByName("auto_link_source", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	countKey, err := source.CreateColumn("link_count", "link-formula", map[string]any{
		"formula": "countlinks", "link_column_key": "alnm",
	})
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := source.DeleteColumn(countKey, ""); err != nil {
			t.Error(err)
		}
	}()

	for _, test := range []struct {
		name string
		sql  string
		want string
	}{
		{"countlinks", "SELECT link_count FROM auto_link_source ORDER BY _pk",
			`[{"link_count":2},{"link_count":1},{"link_count":0}]`},
		{"countlinks_mixed_projection", "SELECT name, link_count, lookup_names AS names, total_number AS total, linked_names AS links FROM auto_link_source ORDER BY _pk",
			`[{"name":"first","link_count":2,"names":["alpha","replica"],"total":30,"links":[{"_pk":1,"display_value":"alpha"},{"_pk":2,"display_value":"replica"}]},{"name":"second","link_count":1,"names":["beta"],"total":30,"links":[{"_pk":3,"display_value":"beta"}]},{"name":"unmatched","link_count":0,"names":[],"total":null,"links":[]}]`},
		{"countlinks_filter_expression_and_order", "SELECT name, link_count + 1 AS adjusted FROM auto_link_source WHERE link_count > 0 ORDER BY link_count DESC",
			`[{"name":"first","adjusted":3},{"name":"second","adjusted":2}]`},
		{"countlinks_zero", "SELECT name FROM auto_link_source WHERE link_count = 0",
			`[{"name":"unmatched"}]`},
		{"countlinks_aggregate", "SELECT SUM(link_count) AS total, COUNT(link_count) AS counted FROM auto_link_source",
			`[{"total":3,"counted":3}]`},
		{"lookup", "SELECT lookup_names AS names, lookup_numbers AS numbers FROM auto_link_source ORDER BY _pk",
			`[{"names":["alpha","replica"],"numbers":[10,20]},{"names":["beta"],"numbers":[30]},{"names":[],"numbers":[]}]`},
		{"rollup", "SELECT total_number, average_number, number_count, min_number, max_number, joined_names FROM auto_link_source ORDER BY _pk",
			`[{"total_number":30,"average_number":15,"number_count":2,"min_number":10,"max_number":20,"joined_names":"alpha replica"},{"total_number":30,"average_number":30,"number_count":1,"min_number":30,"max_number":30,"joined_names":"beta"},{"total_number":null,"average_number":null,"number_count":null,"min_number":null,"max_number":null,"joined_names":null}]`},
		{"mixed_projection", "SELECT name, code, lookup_names AS names, total_number AS total, linked_names AS links FROM auto_link_source WHERE _pk = 1",
			`[{"name":"first","code":"a","names":["alpha","replica"],"total":30,"links":[{"_pk":1,"display_value":"alpha"},{"_pk":2,"display_value":"replica"}]}]`},
		{"link_before_lookup", "SELECT linked_names AS links, lookup_names AS names FROM auto_link_source WHERE _pk = 1",
			`[{"links":[{"_pk":1,"display_value":"alpha"},{"_pk":2,"display_value":"replica"}],"names":["alpha","replica"]}]`},
		{"filter_any", "SELECT name FROM auto_link_source WHERE lookup_names HAS ANY OF ('alpha','beta') ORDER BY _pk",
			`[{"name":"first"},{"name":"second"}]`},
		{"filter_all_with_projection", "SELECT lookup_names AS names, total_number AS total FROM auto_link_source WHERE lookup_numbers HAS ALL OF (10,20)",
			`[{"names":["alpha","replica"],"total":30}]`},
		{"filter_none", "SELECT name FROM auto_link_source WHERE lookup_names HAS NONE OF ('alpha','replica') ORDER BY _pk",
			`[{"name":"second"},{"name":"unmatched"}]`},
		{"filter_exactly", "SELECT name FROM auto_link_source WHERE lookup_names IS EXACTLY ('alpha','replica') ORDER BY _pk",
			`[{"name":"first"}]`},
		{"filter_empty_lookup", "SELECT name FROM auto_link_source WHERE lookup_names IS NULL",
			`[{"name":"unmatched"}]`},
		{"filter_empty_rollup", "SELECT name FROM auto_link_source WHERE total_number IS NULL",
			`[{"name":"unmatched"}]`},
		{"filter_rollup", "SELECT name, lookup_names AS names FROM auto_link_source WHERE average_number >= 20 AND number_count = 1",
			`[{"name":"second","names":["beta"]}]`},
		{"filter_concatenate", "SELECT name FROM auto_link_source WHERE joined_names LIKE '%replica%'",
			`[{"name":"first"}]`},
		{"expression_and_order", "SELECT name, total_number + 1 AS adjusted FROM auto_link_source WHERE total_number > 0 ORDER BY average_number DESC",
			`[{"name":"second","adjusted":31},{"name":"first","adjusted":31}]`},
		{"aggregate", "SELECT SUM(total_number) AS total, COUNT(number_count) AS matched FROM auto_link_source",
			`[{"total":60,"matched":2}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			rows, _, err := execOnBase("basic", test.sql, nil, optimizer.Flags{ConvertKeys: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := sonic.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			var actual, expected any
			if err := sonic.Unmarshal(got, &actual); err != nil {
				t.Fatal(err)
			}
			if err := sonic.UnmarshalString(test.want, &expected); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(actual, expected) {
				t.Fatalf("query: %s\nwant: %s\ngot: %s", test.sql, test.want, got)
			}
		})
	}

	for _, loopJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("join_both_tables_loop=%v", loopJoin), func(t *testing.T) {
			rows, metadata, err := execOnBase("basic", "SELECT s.name, s.lookup_names, s.total_number, t.name, t.lookup_sources, t.source_count FROM auto_link_source s LEFT JOIN auto_link_target t ON s.code = t.code ORDER BY s._pk, t._pk", nil,
				optimizer.Flags{OnlyLoopJoin: loopJoin, OnlyHashJoin: !loopJoin})
			if err != nil {
				t.Fatal(err)
			}
			want := [][]string{
				{`"first"`, `["alpha","replica"]`, `30`, `"alpha"`, `["first"]`, `1`, `31`, `2`},
				{`"first"`, `["alpha","replica"]`, `30`, `"replica"`, `["first"]`, `1`, `31`, `2`},
				{`"second"`, `["beta"]`, `30`, `"beta"`, `["second"]`, `1`, `31`, `2`},
				{`"unmatched"`, `[]`, `null`, `null`, `null`, `null`, `0`, `0`},
			}
			if len(rows) != len(want) {
				t.Fatalf("want %d rows, got %d", len(want), len(rows))
			}
			for i, row := range rows {
				for j, column := range metadata.Columns {
					if got := string(row[column.ID]); got != want[i][j] {
						t.Errorf("row %d column %s: want %s, got %s", i, column.Name, want[i][j], got)
					}
				}
			}
		})
	}
}

func TestAutoLinkListQueries(t *testing.T) {
	ctx := context.Background()
	base, err := bm.GetBase(testdata["basic"], false)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	createTable := func(name string, columns []*sqltypes.Column) *bm.Table {
		id, err := base.CreateTableWithColumns(name, nil, columns)
		if err != nil {
			t.Fatal(err)
		}
		table, err := base.GetTableByID(id, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		return table
	}

	orders := createTable("auto_link_list_orders", []*sqltypes.Column{
		{Name: "order_name", Type: "text"},
		{Name: "sku_list", Type: "list", Data: map[string]any{"list_type": "text"}},
		{Name: "owner", Type: "text"},
	})
	defer func() {
		_ = base.DeleteTable(orders.Id, "")
	}()

	items := createTable("auto_link_list_items", []*sqltypes.Column{
		{Name: "sku", Type: "text"},
		{Name: "item_name", Type: "text"},
		{Name: "owners", Type: "list", Data: map[string]any{"list_type": "text"}},
		{Name: "price", Type: "float64"},
	})
	defer func() {
		_ = base.DeleteTable(items.Id, "")
	}()

	strSlice := func(vals ...any) *sqltypes.SQLSlice {
		return &sqltypes.SQLSlice{ElmtKind: sqltypes.KindString, Elements: vals}
	}

	if err := items.InsertRowsWithPK(ctx, []uint64{2, 1, 3}, []sqltypes.Row{
		{items.ColumnsByName["sku"].Key: "S2", items.ColumnsByName["item_name"].Key: "Mouse", items.ColumnsByName["owners"].Key: strSlice("alice", "bob", "alice"), items.ColumnsByName["price"].Key: float64(20)},
		{items.ColumnsByName["sku"].Key: "S1", items.ColumnsByName["item_name"].Key: "Keyboard", items.ColumnsByName["owners"].Key: strSlice("alice"), items.ColumnsByName["price"].Key: float64(50)},
		{items.ColumnsByName["sku"].Key: "S3", items.ColumnsByName["item_name"].Key: "Monitor", items.ColumnsByName["owners"].Key: strSlice("carol"), items.ColumnsByName["price"].Key: float64(200)},
	}, nil); err != nil {
		t.Fatal(err)
	}

	if _, err := orders.Insert(ctx, []sqltypes.Row{
		{orders.ColumnsByName["order_name"].Key: "OrderA", orders.ColumnsByName["sku_list"].Key: strSlice("S2", "S1", "S2"), orders.ColumnsByName["owner"].Key: "alice"},
		{orders.ColumnsByName["order_name"].Key: "OrderB", orders.ColumnsByName["sku_list"].Key: strSlice("S3"), orders.ColumnsByName["owner"].Key: "bob"},
		{orders.ColumnsByName["order_name"].Key: "OrderEmpty", orders.ColumnsByName["sku_list"].Key: strSlice(), orders.ColumnsByName["owner"].Key: "nobody"},
	}, nil); err != nil {
		t.Fatal(err)
	}

	// orders.linked_by_list: orders.sku_list (list) -> items.sku (text)
	byListKey, err := orders.CreateColumn("linked_by_list", "auto-link", map[string]any{
		"other_table_id":     items.Id,
		"table1_key":         orders.ColumnsByName["sku_list"].Key,
		"table2_key":         items.ColumnsByName["sku"].Key,
		"display_column_key": items.ColumnsByName["item_name"].Key,
	})
	if err != nil {
		t.Fatal(err)
	}
	// orders.linked_by_owner: orders.owner (text) -> items.owners (list)
	byOwnerKey, err := orders.CreateColumn("linked_by_owner", "auto-link", map[string]any{
		"other_table_id":     items.Id,
		"table1_key":         orders.ColumnsByName["owner"].Key,
		"table2_key":         items.ColumnsByName["owners"].Key,
		"display_column_key": items.ColumnsByName["item_name"].Key,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orders.CreateColumn("linked_by_sku_and_owner", "auto-link", map[string]any{
		"other_table_id":     items.Id,
		"table1_key_list":    []string{orders.ColumnsByName["sku_list"].Key, orders.ColumnsByName["owner"].Key},
		"table2_key_list":    []string{items.ColumnsByName["sku"].Key, items.ColumnsByName["owners"].Key},
		"display_column_key": items.ColumnsByName["item_name"].Key,
	}); err != nil {
		t.Fatal(err)
	}
	// items.linked_orders: items.sku (text) -> orders.sku_list (list)
	if _, err := items.CreateColumn("linked_orders", "auto-link", map[string]any{
		"other_table_id":     orders.Id,
		"table1_key":         items.ColumnsByName["sku"].Key,
		"table2_key":         orders.ColumnsByName["sku_list"].Key,
		"display_column_key": orders.ColumnsByName["order_name"].Key,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.CreateColumn("total_by_list", "link-formula", map[string]any{
		"formula": "rollup", "summary_method": "sum", "link_column_key": byListKey,
		"column_key_in_linked_record": items.ColumnsByName["price"].Key,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.CreateColumn("owner_item_count", "link-formula", map[string]any{
		"formula": "countlinks", "link_column_key": byOwnerKey,
	}); err != nil {
		t.Fatal(err)
	}

	if err := items.CreateIndex(ctx, false, []string{"sku"}); err != nil {
		t.Fatal(err)
	}
	if err := items.CreateIndex(ctx, false, []string{"owners"}); err != nil {
		t.Fatal(err)
	}
	if err := orders.CreateIndex(ctx, false, []string{"sku_list"}); err != nil {
		t.Fatal(err)
	}

	const items12 = `[{"_pk":1,"display_value":"Keyboard"},{"_pk":2,"display_value":"Mouse"}]`
	const item2 = `[{"_pk":2,"display_value":"Mouse"}]`
	const item3 = `[{"_pk":3,"display_value":"Monitor"}]`

	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{
			"multi_column_membership",
			"SELECT linked_by_sku_and_owner AS links FROM auto_link_list_orders ORDER BY _pk",
			`[{"links":` + items12 + `},{"links":[]},{"links":[]}]`,
		},
		{
			"both_directions_and_formulas",
			"SELECT order_name, linked_by_list, linked_by_owner, total_by_list, owner_item_count FROM auto_link_list_orders ORDER BY _pk",
			`[` +
				`{"order_name":"OrderA","linked_by_list":` + items12 + `,"linked_by_owner":` + items12 + `,"total_by_list":70,"owner_item_count":2},` +
				`{"order_name":"OrderB","linked_by_list":` + item3 + `,"linked_by_owner":` + item2 + `,"total_by_list":200,"owner_item_count":1},` +
				`{"order_name":"OrderEmpty","linked_by_list":[],"linked_by_owner":[],"total_by_list":null,"owner_item_count":0}` +
				`]`,
		},
		{
			"filter_has_all_of",
			"SELECT order_name FROM auto_link_list_orders WHERE linked_by_list HAS ALL OF ('Keyboard','Mouse')",
			`[{"order_name":"OrderA"}]`,
		},
		{
			"filter_has_any_of_scalar_to_list",
			"SELECT order_name FROM auto_link_list_orders WHERE linked_by_owner HAS ANY OF ('Mouse') ORDER BY _pk",
			`[{"order_name":"OrderA"},{"order_name":"OrderB"}]`,
		},
		{
			"filter_is_null",
			"SELECT order_name FROM auto_link_list_orders WHERE linked_by_list IS NULL",
			`[{"order_name":"OrderEmpty"}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, _, err := execOnBase("basic", tc.sql, nil, optimizer.Flags{ConvertKeys: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := sonic.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			var actual, expected any
			if err := sonic.Unmarshal(got, &actual); err != nil {
				t.Fatal(err)
			}
			if err := sonic.UnmarshalString(tc.want, &expected); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(actual, expected) {
				t.Fatalf("query: %s\nwant: %s\ngot: %s", tc.sql, tc.want, got)
			}
		})
	}

	// Outer SQL LEFT JOIN using IN on list column while both tables compute list-backed auto-links.
	for _, loopJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("outer_in_join_loop=%v", loopJoin), func(t *testing.T) {
			rows, metadata, err := execOnBase("basic",
				"SELECT o.order_name, o.linked_by_list, i.item_name, i.linked_orders FROM auto_link_list_orders o LEFT JOIN auto_link_list_items i ON i.sku IN o.sku_list ORDER BY o._pk, i._pk",
				nil, optimizer.Flags{OnlyLoopJoin: loopJoin, OnlyHashJoin: !loopJoin})
			if err != nil {
				t.Fatal(err)
			}
			want := [][]string{
				{`"OrderA"`, items12, `"Keyboard"`, `[{"_pk":1,"display_value":"OrderA"}]`},
				{`"OrderA"`, items12, `"Mouse"`, `[{"_pk":1,"display_value":"OrderA"}]`},
				{`"OrderB"`, item3, `"Monitor"`, `[{"_pk":2,"display_value":"OrderB"}]`},
				{`"OrderEmpty"`, `[]`, `null`, `null`},
			}
			if len(rows) != len(want) {
				gotBytes, _ := sonic.Marshal(rows)
				t.Fatalf("want %d rows, got %d: %s", len(want), len(rows), string(gotBytes))
			}
			for i, row := range rows {
				for j, col := range metadata.Columns {
					if got := string(row[col.ID]); got != want[i][j] {
						t.Errorf("row %d col %s: want %s, got %s", i, col.Name, want[i][j], got)
					}
				}
			}
		})
	}
}
