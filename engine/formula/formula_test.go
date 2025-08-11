package formula

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"

	uuid2 "github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"
)

type TestCase struct {
	formulaStr string
	tblName    string
	useColumns bool
	result     []interface{}
}
type DateTestCase struct {
	formulaStr   string
	tblName      string
	useColumns   bool
	result       []interface{}
	wantCheckErr bool
}

func runAndCheckCase(t *testing.T, v *TestCase, base *bm.Base) {
	formulaStr := v.formulaStr
	formula, err := parser.Parse(formulaStr)
	if err != nil {
		t.Errorf("failed to parse formula %s: %v", formulaStr, err)
		t.FailNow()
	}
	table, err := base.GetTableByName(v.tblName, false, nil)
	if err != nil {
		t.Errorf("no such table %s in base %s: %v", v.tblName, base.ID, err)
		t.FailNow()
	}

	refs := make(map[string]*parser.ColumnNameExpr)
	err = formula.Check(table.Id, base, refs)
	if err != nil {
		t.Errorf("failed to check formula: %s: %v", formulaStr, err)
	}

	err = calAndCompareRows(formula, base, table, v.result, v.useColumns)
	if err != nil {
		t.Errorf("failed to calculate formula %s: %v", formulaStr, err)
		t.FailNow()
	}
}

func runAndCheckDateCase(t *testing.T, v *DateTestCase, base *bm.Base) {
	formulaStr := v.formulaStr
	formula, err := parser.Parse(formulaStr)
	if err != nil {
		t.Errorf("failed to parse formula %s: %v", formulaStr, err)
		t.FailNow()
	}
	table, err := base.GetTableByName(v.tblName, false, nil)
	if err != nil {
		t.Errorf("no such table %s in base %s: %v", v.tblName, base.ID, err)
		t.FailNow()
	}

	refs := make(map[string]*parser.ColumnNameExpr)
	err = formula.Check(table.Id, base, refs)
	if v.wantCheckErr {
		if err == nil {
			t.Errorf("formula %s should check with error", formulaStr)
			t.FailNow()
		}
	} else {
		if err != nil {
			t.Errorf("failed to check formula: %s: %v", formulaStr, err)
		}
	}

	err = calAndCompareRows(formula, base, table, v.result, v.useColumns)
	if err != nil {
		t.Errorf("failed to calculate formula %s: %v", formulaStr, err)
		t.FailNow()
	}
}

func checkResultBaseOnKind(formula parser.ExprNode, kind sqltypes.Kind, value interface{}, result []interface{}) error {
	if kind == sqltypes.KindTime {
		t1, _ := sqltypes.GetRealTime(value)
		for _, want := range result {
			str, ok := want.(string)
			if !ok {
				continue
			}
			t2, err := utils.ParseTime(str)
			if err != nil {
				continue
			}
			if t1.Unix() == t2.Unix() {
				return nil
			}
		}
	}

	f2, ok := value.(float64)
	if ok {
		for _, want := range result {
			f1, _ := want.(float64)
			if math.IsNaN(f1) && math.IsNaN(f2) {
				return nil
			}
			if math.Abs(f1-f2) <= 0.001 {
				return nil
			}
		}
	}

	for _, want := range result {
		if reflect.DeepEqual(value, want) {
			return nil
		}
	}
	err := fmt.Errorf("wrong result of formula, got %v", value)
	return err
}

func calAndCompareRows(formula parser.ExprNode, base *bm.Base, table *bm.Table, result []interface{}, useColumns bool) error {
	rtx, err := base.NewReadTx()
	if err != nil {
		return err
	}
	defer rtx.Close()

	it, err := table.NewIterator(false, rtx)
	if err != nil {
		return err
	}
	defer it.Close()

	var row sqltypes.SQLRow
	for it.Seek(0); it.Valid(); it.Next() {
		item, err := it.Item()
		if err != nil {
			return err
		}
		row = sqltypes.SQLRow(item.Value)
		kind, value, err := formula.Eval(row, nil)
		if err != nil {
			for _, e := range result {
				if err == e {
					return nil
				}
			}
			return fmt.Errorf("failed to calculate formula %s: %v", formula.Text(), err)
		}
		err = checkResultBaseOnKind(formula, kind, value, result)
		if err != nil {
			return err
		}
	}

	return nil
}

func TestMain(m *testing.M) {
	option.Storage.DataDir = "testdata"
	option.Backup.BackupInterval = 24 * 3600
	option.Others.Env = "test"
	code := m.Run()
	os.Exit(code)
}

func initBase(uuid, path string) (*bm.Base, error) {
	err := fkv.Init()
	if err != nil {
		return nil, err
	}
	err = bm.Init(true, nil)
	if err != nil {
		return nil, err
	}

	f, err := os.Open(path)
	if err != nil {
		err := fmt.Errorf("failed to open dtable test file: %v", err)
		return nil, err
	}
	var buf bytes.Buffer
	buf.ReadFrom(f)
	err = bm.SetBase(uuid, buf.Bytes())
	if err != nil {
		err := fmt.Errorf("failed to set base to dtable cache: %v", err)
		return nil, err
	}

	b, err := bm.GetBase(uuid, false)
	if err != nil {
		err := fmt.Errorf("failed to get base: %w", err)
		return nil, err
	}
	return b, nil
}

func TestBaseFormula(t *testing.T) {
	uuid := testBaseFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testBaseFormula(t *testing.T) string {
	list := []TestCase{
		{"10+'12 %'", "Table1", false, []interface{}{10.12}},
		{"10+' 12 % '", "Table1", false, []interface{}{10.12}},
		{"10+' 12,,,% '", "Table1", false, []interface{}{10.12}},
		{"1.000000>=1.000001", "Table1", false, []interface{}{true}},
		{"1.000001>1.000000", "Table1", false, []interface{}{false}},
		{"1.000001<=1", "Table1", false, []interface{}{true}},
		{"1<1.0000001", "Table1", false, []interface{}{false}},
		{"1.000001=1.000000", "Table1", false, []interface{}{true}},
		{"1.0000001<>1.000000", "Table1", false, []interface{}{false}},
		{"1+1", "Table1", false, []interface{}{2.0}},
		{"1+true()", "Table1", false, []interface{}{2.0}},
		{"1+'abc'", "Table1", false, []interface{}{parser.ErrValue}},
		{"true()+false()", "Table1", false, []interface{}{1.0}},
		{"{single_select_col}", "Table2", true, []interface{}{"", "tag1", "tag2", ""}},
		{"{multiple_select_col}", "Table2", true, []interface{}{"", "tag1, tag2, tag3", "tag1, tag3, tag5", ""}},
		{"1+{Detail}", "Table1", true, []interface{}{parser.ErrValue, "2015-08-03 21:23", parser.ErrValue, parser.ErrValue, "2010-01-12 08:15", "2019-11-19 09:10", parser.ErrValue}},
		{"{Detail}+1", "Table1", true, []interface{}{parser.ErrValue, "2015-08-03 21:23", parser.ErrValue, parser.ErrValue, "2010-01-12 08:15", "2019-11-19 09:10", parser.ErrValue}},
		{"{Detail}+{Detail}", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"{Detail}+'abc'", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"'abc'+'abc'", "Table1", false, []interface{}{parser.ErrValue}},
		{"1-1", "Table1", false, []interface{}{0.0}},
		{"1-true()", "Table1", false, []interface{}{0.0}},
		{"1-'abc'", "Table1", false, []interface{}{parser.ErrValue}},
		{"true()-false()", "Table1", false, []interface{}{1.0}},
		{"1-{Detail}", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"{Detail}-1", "Table1", true, []interface{}{parser.ErrValue, "2015-08-01 21:23", parser.ErrValue, parser.ErrValue, "2010-01-10 08:15", "2019-11-17 09:10", parser.ErrValue}},
		{"{Detail}-{Detail}", "Table1", true, []interface{}{parser.ErrValue, 0.0, parser.ErrValue, parser.ErrValue, 0.0, 0.0, parser.ErrValue}},
		{"{Detail}-'abc'", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"'abc'-'abc'", "Table1", false, []interface{}{parser.ErrValue}},
		{"12/2", "Table1", false, []interface{}{6.0}},
		{"12/0", "Table1", false, []interface{}{parser.ErrDivZero}},
		{"100/{Number1}", "Table1", true, []interface{}{10.0, 50.0, 10.0, parser.ErrDivZero, -25.0, 1.5001500150015001, parser.ErrDivZero}},
		{"12%2", "Table1", false, []interface{}{0.0}},
		{"12%0", "Table1", false, []interface{}{parser.ErrDivZero}},
		{"10%{Number1}", "Table1", true, []interface{}{0.0, 0.0, 0.0, parser.ErrDivZero, 2.0, 10.0, parser.ErrDivZero}},
		{"{guose}&{tianxiang}", "Table1", true, []interface{}{"小美0很好0", "小美1很好1", "小美2很好2", "小美2很好2", "小美2很好2", "小美2很好2", ""}},
		{"{guose}&{binaryAndFormatNum_col}", "Table1", true, []interface{}{"小美07.323.423.452,322K", "小美1500,000K", "小美20,322K", "小美26,323K", "小美2-246,893K", "小美2", ""}},
		{"'aaa'&'bbb'", "Table1", false, []interface{}{"aaabbb"}},
		{"1>1", "Table1", false, []interface{}{false}},
		{"1>true()", "Table1", false, []interface{}{parser.ErrValue}},
		{"1>'abc'", "Table1", false, []interface{}{parser.ErrValue}},
		{"true()>false()", "Table1", false, []interface{}{true}},
		{"1>{Detail}", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"{Detail}>1", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"{Detail}>{Detail}", "Table1", true, []interface{}{parser.ErrValue, false, parser.ErrValue, parser.ErrValue, false, false, parser.ErrValue}},
		{"{Detail}>'abc'", "Table1", true, []interface{}{parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"'abc'>'abc'", "Table1", false, []interface{}{false}},
		{"1>=1", "Table1", false, []interface{}{true}},
		{"{Date1}>={Date2}", "Table1", true, []interface{}{parser.ErrValue, true, true, true, parser.ErrValue, false, parser.ErrValue}},
		{"1<1", "Table1", false, []interface{}{false}},
		{"1<=1", "Table1", false, []interface{}{true}},
		{"{Date1}<{Date2}", "Table1", true, []interface{}{parser.ErrValue, false, false, false, parser.ErrValue, true, parser.ErrValue}},
		{"{Date1}<={Date2}", "Table1", true, []interface{}{parser.ErrValue, false, false, false, parser.ErrValue, true, parser.ErrValue}},
		{"1=1", "Table1", false, []interface{}{true}},
		{"{Date1}={Date2}", "Table1", true, []interface{}{parser.ErrValue, false, false, false, parser.ErrValue, false, parser.ErrValue}},
		{"1<>1", "Table1", false, []interface{}{false}},
		{"{Date1}<>{Date2}", "Table1", true, []interface{}{parser.ErrValue, true, true, true, parser.ErrValue, true, parser.ErrValue}},
		{"2^3", "Table1", false, []interface{}{8.0}},
		{"{Number1}^3", "Table1", true, []interface{}{1000.0, 8.0, 1000.0, 0.0, -64.0, 296207.41629599995, 0.0}},
		{"DateAdd(now(),6,'hours') - now()", "Table1", false, []interface{}{float64(0.25)}},

		// Some tests for number and string operations
		{"'2'*'3'", "Table3", false, []interface{}{6.0}},
		{"'3'*3", "Table3", false, []interface{}{9.0}},
		{"'3'/3", "Table3", false, []interface{}{1.0}},
		{"'9'/'3'", "Table3", false, []interface{}{3.0}},
		{"2+'3'", "Table3", false, []interface{}{5.0}},
		{"'4'+'5'", "Table3", false, []interface{}{9.0}},
		{"2-'5'", "Table3", false, []interface{}{-3.0}},
		{"2.5*'2'", "Table3", false, []interface{}{5.0}},
		{"{text-Num1}*{text-Num2}", "Table3", true, []interface{}{1000.0, -36.0, 16.5}},
		{"{text-Num2}/{duration-col1}", "Table3", true, []interface{}{1.0, 0.05, 0.1}},
		{"({text-Num1}+{text-Num2})/{number1}", "Table3", true, []interface{}{55.0, 9.0, 17.0}},
		{"{text-Num1}*{duration-col2}", "Table3", true, []interface{}{500.0, -24.0, 11.0}},
		{"{duration-col1}*{duration-col2}/{number2}", "Table3", true, []interface{}{10.0, -20.0, 12.0}},
		{"10 + {text-num3}", "Table1", false, []interface{}{11.0, 10.12, 10.0, 11.0, 10.0, parser.ErrValue, 10.205}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable3.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}

func TestMathFormula(t *testing.T) {
	uuid := testMathFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testMathFormula(t *testing.T) string {
	list := []TestCase{
		{"abs(-6)", "Table1", false, []interface{}{6.0}},
		{"abs(6)", "Table1", false, []interface{}{6.0}},
		{"abs({Number1})", "Table1", true, []interface{}{10.0, 2.0, 10.0, 0.0, 4.0, 66.66, 0.0}},
		{"add(1,1)", "Table1", false, []interface{}{2.0}},
		{"add({Number1},{Number2})", "Table1", true, []interface{}{22.0, 10.0, 10.0, 0.0, 84.0, 76.74, 0.0}},
		{"divide(12,6)", "Table1", false, []interface{}{2.0}},
		{"divide({Number1},{Number2})", "Table1", true, []interface{}{0.83333333, 0.25, parser.ErrDivZero, parser.ErrDivZero, -0.04545455, 6.61309524, parser.ErrDivZero}},
		{"mod(6,12)", "Table1", false, []interface{}{6.0}},
		{"mod(6,-13)", "Table1", false, []interface{}{-6.0}},
		{"mod(6,0)", "Table1", false, []interface{}{parser.ErrDivZero}},
		{"mod({Number1},{Number2})", "Table1", true, []interface{}{10.0, 2.0, parser.ErrDivZero, parser.ErrDivZero, -4.0, 6.18, parser.ErrDivZero}},
		{"equal(6,12)", "Table1", false, []interface{}{false}},
		{"equal(6,6)", "Table1", false, []interface{}{true}},
		{"equal({Number1},{Number2})", "Table1", true, []interface{}{false, false, false, true, false, false, true}},
		{"greater(6,12)", "Table1", false, []interface{}{false}},
		{"greater(12,6)", "Table1", false, []interface{}{true}},
		{"greater({Number1},{Number2})", "Table1", true, []interface{}{false, false, true, false, false, true, false}},
		{"greatereq(6,12)", "Table1", false, []interface{}{false}},
		{"greatereq(12,6)", "Table1", false, []interface{}{true}},
		{"greatereq({Number1},{Number2})", "Table1", true, []interface{}{false, false, true, true, false, true, true}},
		{"lessthan(6,12)", "Table1", false, []interface{}{true}},
		{"lessthan(12,6)", "Table1", false, []interface{}{false}},
		{"lessthan({Number1},{Number2})", "Table1", true, []interface{}{true, true, false, false, true, false, false}},
		{"lessthaneq(6,12)", "Table1", false, []interface{}{true}},
		{"lessthaneq(12,6)", "Table1", false, []interface{}{false}},
		{"lessthaneq({Number1},{Number2})", "Table1", true, []interface{}{true, true, false, true, true, false, true}},
		{"multiply(12,6)", "Table1", false, []interface{}{72.0}},
		{"multiply({Number1},{Number2})", "Table1", true, []interface{}{120.0, 16.0, 0.0, 0.0, -352.0, 671.9328, 0.0}},
		{"power(2,4)", "Table1", false, []interface{}{16.0}},
		{"power({Number1},{Number2})", "Table1", true, []interface{}{1000000000000.0, 256.0, 1.0, parser.ErrValue, 9.578097130411805e+52, 2.424165789153331e+18, parser.ErrValue}},
		{"subtract(12,6.0)", "Table1", false, []interface{}{6.0}},
		{"subtract({Number1},{Number2})", "Table1", true, []interface{}{-2.0, -6.0, 10.0, 0.0, -92.0, 56.58, 0.0}},
		{"sum(12,6,2)", "Table1", false, []interface{}{20.0}},
		{"sum({Number1},{Number2},{Number1})", "Table1", true, []interface{}{32.0, 12.0, 20.0, 0.0, 80.0, 143.4, 0.0}},
		{"sum({Number1},12,{Number1})", "Table1", true, []interface{}{32.0, 16.0, 32.0, 12.0, 4.0, 145.32, 12.0}},
		{"unequal(6,12)", "Table1", false, []interface{}{true}},
		{"unequal(6,6)", "Table1", false, []interface{}{false}},
		{"unequal({Number1},{Number2})", "Table1", true, []interface{}{true, true, true, false, true, true, false}},
		{"ceiling(12.13,3)", "Table3", false, []interface{}{15.0}},
		{"ceiling(12.13,1)", "Table3", false, []interface{}{13.0}},
		{"ceiling('ace',1)", "Table3", false, []interface{}{parser.ErrValue}},
		{"ceiling({Number3},1)", "Table3", true, []interface{}{1.0, 2.0, 3.0, 0.0, parser.ErrValue, -2.0, -1.0, 0.0, 0.0, 0.0, 0.0}},
		{"even(13.13)", "Table3", false, []interface{}{14.0}},
		{"even({Number3})", "Table3", true, []interface{}{2.0, 2.0, 4.0, 0.0, parser.ErrValue, -2.0, 0.0, 0.0, 0.0, 0.0, 0.0}},
		{"exp(1)", "Table1", false, []interface{}{2.718281828459045}},
		{"exp({Number5})", "Table3", true, []interface{}{7.3890561, 54.59815003, 7.3890561, 1.0, 1.0, 7.3890561, 7.3890561, 7.3890561, 7.3890561, 1.0, 1.0}},
		{"floor(0.12, 1)", "Table1", false, []interface{}{0.0}},
		{"floor({Number3}, 1)", "Table3", true, []interface{}{0.0, 1.0, 2.0, 0.0, parser.ErrValue, -3.0, -2.0, -1.0, 0.0, 0.0, 0.0}},
		{"ln(2.718281828459045)", "Table1", false, []interface{}{1.0}},
		{"ln(E)", "Table1", false, []interface{}{1.0}},
		{"ln({Number3})", "Table3", true, []interface{}{-0.7985076962177716, 0.207014169384326, 0.85015092936961, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"ln({Number6})", "Table3", true, []interface{}{0.0, parser.ErrValue, parser.ErrValue, 0.693147180559945, parser.ErrValue, 0.0, parser.ErrValue, parser.ErrValue, 0.693147180559945, parser.ErrValue, parser.ErrValue}},
		{"lg(10)", "Table1", false, []interface{}{1.0}},
		{"lg({Number4})", "Table3", true, []interface{}{2.0, 1.0, -1.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, 3.0, parser.ErrValue, 1.0, parser.ErrValue, parser.ErrValue}},
		{"log(10)", "Table1", false, []interface{}{1.0}},
		{"log(100,10)", "Table1", false, []interface{}{2.0}},
		{"log({Number4})", "Table3", true, []interface{}{2.0, 1.0, -1.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, 3.0, parser.ErrValue, 1.0, parser.ErrValue, parser.ErrValue}},
		{"log({Number4}, 10)", "Table3", true, []interface{}{2.0, 1.0, -1.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, 3.0, parser.ErrValue, 1.0, parser.ErrValue, parser.ErrValue}},
		{"log({Number1}, {Number5})", "Table3", true, []interface{}{parser.ErrValue, 2.0, 2.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue}},
		{"odd(110.23)", "Table1", false, []interface{}{111.0}},
		{"odd({Number3})", "Table3", true, []interface{}{1.0, 3.0, 3.0, 1.0, parser.ErrValue, -1.0, -1.0, 1.0, 1.0, 1.0, 1.0}},
		{"sqrt(4)", "Table1", false, []interface{}{2.0}},
		{"sqrt(-4)", "Table1", false, []interface{}{parser.ErrValue}},
		{"sqrt({Number1})", "Table3", true, []interface{}{0.0, 4.0, 2.0, 1.41421356, 0.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, 0.0, 0.0}},
		{"int(-2.34)", "Table1", false, []interface{}{-3.0}},
		{"int({Number2})", "Table1", true, []interface{}{12.0, 8.0, 0.0, 0.0, 88.0, 10.0, 0.0}},
		{"round(-2.34)", "Table1", false, []interface{}{-2.0}},
		{"round(-2.34, 1)", "Table1", false, []interface{}{-2.3}},
		{"round({Number2})", "Table3", true, []interface{}{-13.0, 124.0, -124.0, 23.0, parser.ErrValue, 670.0, 2345.0, 9999.0, 123.0, 124.0, 0.0}},
		{"round({Number2},{Number6})", "Table3", true, []interface{}{-12.6, 0.0, -100.0, 23.0, parser.ErrValue, 670.0, 0.0, 10000.0, 123.23, 124.0, 0.0}},
		{"rounddown(-2.34)", "Table1", false, []interface{}{-2.0}},
		{"rounddown(-2.55, 1)", "Table1", false, []interface{}{-2.5}},
		{"rounddown({Number2})", "Table3", true, []interface{}{-12.0, 123.0, -123.0, 23.0, parser.ErrValue, 670.0, 2345.0, 9999.0, 123.0, 123.0, 0.0}},
		{"rounddown({Number2},{Number6})", "Table3", true, []interface{}{-12.5, 0.0, -100.0, 23.0, parser.ErrValue, 670.0, 0.0, 9900.0, 123.23, 123.0, 0.0}},
		{"roundup(-2.34)", "Table1", false, []interface{}{-3.0}},
		{"roundup(-2.55, 1)", "Table1", false, []interface{}{-2.6}},
		{"roundup({Number2})", "Table3", true, []interface{}{-13.0, 124.0, -124.0, 23.0, parser.ErrValue, 670.0, 2345.0, 9999.0, 124.0, 124.0, 0.0}},
		{"roundup({Number2},{Number6})", "Table3", true, []interface{}{-12.6, 10000.0, -200.0, 23.0, parser.ErrValue, 670.0, 10000.0, 10000.0, 123.24, 124.0, 0.0}},
		{"sign(-2.34)", "Table1", false, []interface{}{-1.0}},
		{"sign({Number6})", "Table3", true, []interface{}{1.0, -1.0, -1.0, 1.0, 0.0, 1.0, -1.0, -1.0, 1.0, 0.0, 0.0}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable1.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}

func TestTextFormula(t *testing.T) {
	uuid := testTextFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testTextFormula(t *testing.T) string {
	list := []TestCase{
		{"concatenate('Sea', 'Table')", "Table1", false, []interface{}{"SeaTable"}},
		{"CONCATENATE({Name}, {guose}, {tianxiang})", "Table1", true, []interface{}{"小强0小美0很好0", "小强1小美1很好1", "小强2小美2很好2", "小强2小美2很好2", "小强2小美2很好2", "小强2小美2很好2", ""}},
		{"CONCATENATE({Name}, ' 和 ', {guose})", "Table1", true, []interface{}{"小强0 和 小美0", "小强1 和 小美1", "小强2 和 小美2", "小强2 和 小美2", "小强2 和 小美2", "小强2 和 小美2", " 和 "}},
		// enable_precision is false, so concatenate result should contain decimal points.
		{"CONCATENATE({binaryAndFormatNum_col}, {Name})", "Table1", true, []interface{}{"123.4567小强0", "0.456793895899小强1", "-123.4567小强2", "-4 567小强2", "0.456725125小强2", "0小强2", ""}},
		{"{Name}&'-'&{percent}", "Table1", true, []interface{}{"小强0-10%", "小强1-23%", "小强2-200%", "小强2-1000%", "小强2--15%", "小强2-0%", "-"}},
		{"{Name}& '+' &{percent1}", "Table1", true, []interface{}{"小强0+1.00%", "小强1+100.00%", "小强2+23.00%", "小强2+1000.00%", "小强2+-100.00%", "小强2+0.00%", "+"}},
		{"{Name}& '+' &{number_default}", "Table1", true, []interface{}{"小强0+1", "小强1+2", "小强2+3", "小强2+4", "小强2+5", "小强2+0", "+"}},
		{"exact('Sea', 'Table')", "Table1", false, []interface{}{false}},
		{"exact('dtable', 'dtable')", "Table1", false, []interface{}{true}},
		{"EXACT({Number1}, {Number2})", "Table1", true, []interface{}{false, false, false, true, false, false, true}},
		{"len('SeaTable')", "Table1", false, []interface{}{8.0}},
		{"len({Number1})", "Table1", true, []interface{}{2.0, 1.0, 2.0, 0.0, 2.0, 5.0, 0.0}},
		{"lower('SeaTable')", "Table1", false, []interface{}{"seatable"}},
		{"lower({String1})", "Table1", true, []interface{}{"", "seatable", "超级表格", "winter is coming", " formula of strings ", "", ""}},
		{"upper('SeaTable')", "Table1", false, []interface{}{"SEATABLE"}},
		{"upper({String1})", "Table1", true, []interface{}{"", "SEATABLE", "超级表格", "WINTER IS COMING", " FORMULA OF STRINGS ", "", ""}},
		{"trim(' SeaTable ')", "Table1", false, []interface{}{"SeaTable"}},
		{"trim({String1})", "Table1", true, []interface{}{"", "SeaTable", "超级表格", "Winter is coming", "formula of strings", "", ""}},
		{"trim('a     b')", "Table1", false, []interface{}{"a b"}},
		{"find('SeaTable')", "Table1", false, []interface{}{""}},
		{"find('2', '123')", "Table1", false, []interface{}{2.0}},
		{"find('', '123')", "Table1", false, []interface{}{1.0}},
		{"find('2', '123', 3)", "Table1", false, []interface{}{parser.ErrValue}},
		{"find({text1}, {text2}, {text3})", "Table3", true, []interface{}{2.0, 3.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, 4.0, parser.ErrValue, parser.ErrValue}},
		{"find({text4}, {text2}, {text3})", "Table3", true, []interface{}{parser.ErrValue, 3.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, 4.0, parser.ErrValue, parser.ErrValue}},
		{"left('SeaTable')", "Table1", false, []interface{}{"S"}},
		{"left('SeaTable', 1)", "Table1", false, []interface{}{"S"}},
		{"left({text2}, {text3})", "Table3", true, []interface{}{"q", "qw", "qwert", "", "", "", "q", parser.ErrValue, "", ""}},
		{"mid('SeaTable is very good', 1, 8)", "Table1", false, []interface{}{"SeaTable"}},
		{"mid({text2}, {text3}, 2)", "Table3", true, []interface{}{"qw", "we", "t", parser.ErrValue, parser.ErrValue, "", "qw", parser.ErrValue, parser.ErrValue, ""}},
		{"REPLACE('SeaTable is very good.', 1, 8, 'Seafile')", "Table1", false, []interface{}{"Seafile is very good."}},
		{"REPLACE({text2}, {text3}, 2, 'yy')", "Table3", true, []interface{}{"yyert", "qyyrt", "qweryy", parser.ErrValue, parser.ErrValue, "yy", "yyert", parser.ErrValue, parser.ErrValue}},
		{"rept('Sea', 3)", "Table1", false, []interface{}{"SeaSeaSea"}},
		{"rept({text2}, {text3})", "Table3", true, []interface{}{"qwert", "qwertqwert", "qwertqwertqwertqwertqwert", "", "", "", "qwert", parser.ErrValue, "", ""}},
		{"right('SeaTable')", "Table1", false, []interface{}{"e"}},
		{"right('SeaTable is very good.', 5)", "Table1", false, []interface{}{"good."}},
		{"right({text2}, {text3})", "Table3", true, []interface{}{"t", "rt", "qwert", "", "", "", "t", parser.ErrValue, "", ""}},
		{"search('sea', 'Seafile', 1)", "Table1", false, []interface{}{1.0}},
		{"search({text1}, {text2}, {text3})", "Table3", true, []interface{}{2.0, 3.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, 4.0, parser.ErrValue, parser.ErrValue}},
		{"search({text4}, {text2}, {text3})", "Table3", true, []interface{}{2.0, 3.0, parser.ErrValue, parser.ErrValue, parser.ErrValue, parser.ErrValue, 4.0, parser.ErrValue, parser.ErrValue}},
		{"substitute('SeaTableTable', 'Table', 'file')", "Table1", false, []interface{}{"Seafilefile"}},
		{"substitute('SeaTableTable', 'Table', 'file', 0)", "Table1", false, []interface{}{parser.ErrValue}},
		{"SUBSTITUTE('else', 'e', 'yy', {text5})", "Table3", true, []interface{}{"yylse", "elsyy", "yylse", parser.ErrValue, "else", parser.ErrValue, parser.ErrValue, "yylse", parser.ErrValue, ""}},
		{"T('sea')", "Table1", false, []interface{}{"sea"}},
		{"T({text5})", "Table3", true, []interface{}{"1", "2", "1", "", "4", "", "0", "1", "", ""}},
		{"Text(123, 'yuan')", "Table1", false, []interface{}{"¥123.000000"}},
		{"Text({Number1}, 'dollar')", "Table1", true, []interface{}{"$10.000000", "$2.000000", "$10.000000", "", "$-4.000000", "$66.660000", ""}},
		{"Text({Number1})", "Table1", false, []interface{}{"10", "2", "10", "", "-4", "66.66", ""}},
		{"Value('E123')", "Table1", false, []interface{}{float64(123)}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable2.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}

func TestDateFormula(t *testing.T) {
	uuid := testDateFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testDateFormula(t *testing.T) string {
	list := []DateTestCase{
		{"day('2019-11-18')", "Table1", false, []interface{}{18.0}, false},
		{"day('09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"day({Date1})", "Table1", true, []interface{}{parser.ErrValue, 26.0, 24.0, 18.0, 2.0, 8.0, parser.ErrValue}, false},
		{"DAYS('2019-05-17', '2019-11-18')", "Table1", false, []interface{}{185.0}, false},
		{"DAYS('2019-05-17', '09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"days({Date2}, {Date1})", "Table1", true, []interface{}{parser.ErrValue, 2637.0, 346.0, 84.0, parser.ErrValue, -449.0, parser.ErrValue}, false},
		{"hour('2019-11-18 14:18')", "Table1", false, []interface{}{14.0}, false},
		{"hour('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"hour({Detail})", "Table1", true, []interface{}{parser.ErrValue, 21.0, parser.ErrValue, parser.ErrValue, 8.0, 9.0, parser.ErrValue}, false},
		{"HOURS('2020-05-17 13:14', '2020-05-17 15:14')", "Table1", false, []interface{}{2.0}, false},
		{"HOURS('2020-05-17 13:14', '09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"HOURS({Date2}, {Date1})", "Table1", true, []interface{}{parser.ErrValue, 63300.0, 8316.0, 2028.0, parser.ErrValue, -10776.0, parser.ErrValue}, false},
		{"MINUTE('2019-11-18 14:18')", "Table1", false, []interface{}{18.0}, false},
		{"MINUTE('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"minute({Detail})", "Table1", true, []interface{}{parser.ErrValue, 23.0, parser.ErrValue, parser.ErrValue, 15.0, 10.0, parser.ErrValue}, false},
		{"NETWORKDAYS('2019-08-26 12:23','2012-06-06', '2013-10-01', '2016-05-02', '2019-10-03')", "Table1", false, []interface{}{-1882.0}, false},
		{"NETWORKDAYS('2019-11-18', '2019-11-24', '2019-11-23', '2019-11-24')", "Table1", false, []interface{}{5.0}, false},
		{"NETWORKDAYS({Date2}, {Date1}, '2013-10-01', '2016-05-02', '2019-10-03')", "Table1", true, []interface{}{parser.ErrValue, 1882.0, 247.0, 60.0, parser.ErrValue, -321.0, parser.ErrValue}, false},
		{"MONTH('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"MONTH('2019-11-18')", "Table1", false, []interface{}{11.0}, false},
		{"MONTH({Date1})", "Table1", true, []interface{}{parser.ErrValue, 8.0, 8.0, 11.0, 1.0, 8.0, parser.ErrValue}, false},
		{"Year('2019-11-18')", "Table1", false, []interface{}{2019.0}, false},
		{"Year('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"year({Date1})", "Table1", true, []interface{}{parser.ErrValue, 2019.0, 2016.0, 2019.0, 2020.0, 2018.0, parser.ErrValue}, false},
		{"SECOND('2019-11-18 12:23:32')", "Table1", false, []interface{}{32.0}, false},
		{"SECOND('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"SECOND({Date1})", "Table1", true, []interface{}{parser.ErrValue, 0.0, 0.0, 0.0, 0.0, 0.0, parser.ErrValue}, false},
		{"WEEKDAY('2019-12-04')", "Table1", false, []interface{}{4.0}, false},
		{"WEEKDAY('09322021123')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"WEEKDAY('2019-12-04', 'monday')", "Table1", false, []interface{}{3.0}, false},
		{"WEEKDAY({Date1})", "Table1", true, []interface{}{parser.ErrValue, 2.0, 4.0, 2.0, 5.0, 4.0, parser.ErrValue}, false},
		{"WEEKDAY({Date1}, 'monday')", "Table1", true, []interface{}{parser.ErrValue, 1.0, 3.0, 1.0, 4.0, 3.0, parser.ErrValue}, false},
		{"WEEKNUM('2020-01-13', 2)", "Table1", false, []interface{}{3.0}, false},
		{"WEEKNUM('09322021123',2)", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"WEEKNUM({Date1})", "Table1", true, []interface{}{parser.ErrValue, 35.0, 35.0, 47.0, 1.0, 32.0, parser.ErrValue}, false},
		{"WEEKNUM({Date1}, 1)", "Table1", true, []interface{}{parser.ErrValue, 35.0, 35.0, 47.0, 1.0, 32.0, parser.ErrValue}, false},
		{"dateAdd('2020-02-03', 2, 'years')", "Table1", false, []interface{}{"2022-02-03"}, false},
		{"dateAdd('09322021123', 2, 'years')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"dateAdd('2020-02-03 08:00', -2, 'years')", "Table1", false, []interface{}{"2018-02-03 08:00"}, false},
		{"dateAdd('2020-02-03', 2, 'months')", "Table1", false, []interface{}{"2020-04-03"}, false},
		{"dateAdd('2020-02-03 22:22', -2, 'weeks')", "Table1", false, []interface{}{"2020-01-20 22:22"}, false},
		{"dateAdd('2020-02-03', 2, 'days')", "Table1", false, []interface{}{"2020-02-05"}, false},
		{"dateAdd('2020-02-03 23:34', -2, 'hours')", "Table1", false, []interface{}{"2020-02-03 21:34"}, false},
		{"dateAdd('2020-02-03 08:00', 2, 'hours')", "Table1", false, []interface{}{"2020-02-03 10:00"}, false},
		{"dateAdd('2020-02-03 09:00', -2, 'minutes')", "Table1", false, []interface{}{"2020-02-03 08:58"}, false},
		{"dateAdd('2020-02-03 08:58', 2, 'minutes')", "Table1", false, []interface{}{"2020-02-03 09:00"}, false},
		{"dateAdd('2020-02-03 22:22:22', -2, 'seconds')", "Table1", false, []interface{}{"2020-02-03 22:22:20"}, false},
		{"dateAdd('2020-02-03 22:22:20', 2, 'seconds')", "Table1", false, []interface{}{"2020-02-03 22:22:22"}, false},
		{"dateAdd({Date1}, 2, 'years')", "Table1", true, []interface{}{parser.ErrValue, "2021-08-26 12:23:00", "2018-08-24 12:23", "2021-11-18 12:23", "2022-01-02 12:23", "2020-08-08 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, -2, 'years')", "Table1", true, []interface{}{parser.ErrValue, "2017-08-26 12:23", "2014-08-24 12:23", "2017-11-18 12:23", "2018-01-02 12:23", "2016-08-08 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, -2, 'months')", "Table1", true, []interface{}{parser.ErrValue, "2019-06-26 12:23", "2016-06-24 12:23", "2019-09-18 12:23", "2019-11-02 12:23", "2018-06-08 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, 2, 'months')", "Table1", true, []interface{}{parser.ErrValue, "2019-10-26 12:23", "2016-10-24 12:23", "2020-01-18 12:23", "2020-03-02 12:23", "2018-10-08 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, -1, 'weeks')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-19 12:23", "2016-08-17 12:23", "2019-11-11 12:23", "2019-12-26 12:23", "2018-08-01 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, 1, 'days')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-27 12:23", "2016-08-25 12:23", "2019-11-19 12:23", "2020-01-03 12:23", "2018-08-09 00:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, -4, 'hours')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 08:23", "2016-08-24 08:23", "2019-11-18 08:23", "2020-01-02 08:23", "2018-08-07 20:00", parser.ErrValue}, false},
		{"dateAdd({Date1}, -5, 'minutes')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 12:18", "2016-08-24 12:18", "2019-11-18 12:18", "2020-01-02 12:18", "2018-08-07 23:55", parser.ErrValue}, false},
		{"dateAdd({Date1}, -3, 'seconds')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 12:22:57", "2016-08-24 12:22:57", "2019-11-18 12:22:57", "2020-01-02 12:22:57", "2018-08-07 23:59:57", parser.ErrValue}, false},
		{"eomonth('2019-12-04', -8)", "Table1", false, []interface{}{"2019-04-30"}, false},
		{"eomonth('09322021123', -8)", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"eomonth('2019-12-04', 3)", "Table1", false, []interface{}{"2020-03-31"}, false},
		{"eomonth({Detail}, -2)", "Table1", true, []interface{}{parser.ErrValue, "2015-06-30", parser.ErrValue, parser.ErrValue, "2009-11-30", "2019-09-30", parser.ErrValue}, false},
		{"months('2019-08-13', '2019-12-04')", "Table1", false, []interface{}{3.0}, false},
		{"months('2019-08-03', '2019-12-31')", "Table1", false, []interface{}{4.0}, false},
		{"months('09322021123', '2019-12-31')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"months('2019-12-05','2019-08-07')", "Table1", false, []interface{}{-3.0}, false},
		{"months('2019-12-05','2019-08-03')", "Table1", false, []interface{}{-4.0}, false},
		{"months({Date1}, {Date2})", "Table1", true, []interface{}{parser.ErrValue, -86.0, -11.0, -2.0, parser.ErrValue, 14.0, parser.ErrValue}, false},
		{"dateDif('2020-01-01', '2020-01-02')", "Table1", false, []interface{}{86400.0}, false},
		{"dateDif('2018-01-01', '2020-01-01', 'Y')", "Table1", false, []interface{}{2.0}, false},
		{"dateDif('2020-11-11', '2020-12-12', 'M')", "Table1", false, []interface{}{1.0}, false},
		{"dateDif('2019-06-01', '2020-08-15', 'D')", "Table1", false, []interface{}{441.0}, false},
		{"dateDif('2019-06-01', '2020-08-15', 'YD')", "Table1", false, []interface{}{75.0}, false},
		{"dateDif('2019-06-01', '2020-08-15', 'YM')", "Table1", false, []interface{}{2.0}, false},
		{"dateDif('2019-06-01', '2020-08-15', 'MD')", "Table1", false, []interface{}{14.0}, false},
		{"dateDif('2020-11-07 23:58', '2020-12-07 01:00', 'D')", "Table1", false, []interface{}{30.0}, false},
		{"dateDif('2020-12-07 23:58', '2020-11-07 01:00', 'D')", "Table1", false, []interface{}{-30.0}, false},
		{"dateDif('2020-11-07', '2020-12-07', 'ABC')", "Table1", false, []interface{}{parser.ErrValue}, false},
		{"dateDif('2020-11-07', '09322021', 'D')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"dateDif({Date1}, {Date2}, 'Y')", "Table1", true, []interface{}{parser.ErrValue, -7.0, 0.0, 0.0, parser.ErrValue, 1.0, parser.ErrValue}, false},
		{"dateDif({Date2}, {Date1}, 'M')", "Table1", true, []interface{}{parser.ErrValue, 86.0, 11.0, 2.0, parser.ErrValue, -14.0, parser.ErrValue}, false},
		{"dateDif({Date1}, {Date2}, 'D')", "Table1", true, []interface{}{parser.ErrValue, -2637.0, -346.0, -84.0, parser.ErrValue, 449.0, parser.ErrValue}, false},
		{"dateDif({Date1}, {Date2}, 'YD')", "Table1", true, []interface{}{parser.ErrValue, -81.0, -347.0, -84.0, parser.ErrValue, 84.0, parser.ErrValue}, false},
		{"dateDif({Date2}, {Date1}, 'YM')", "Table1", true, []interface{}{parser.ErrValue, 2.0, 11.0, 2.0, parser.ErrValue, -2.0, parser.ErrValue}, false},
		{"dateDif({Date2}, {Date1}, 'MD')", "Table1", true, []interface{}{parser.ErrValue, 20.0, 11.0, 23.0, parser.ErrValue, -23.0, parser.ErrValue}, false},
		{"date(2020,1,1)", "Table1", false, []interface{}{"2020-01-01"}, false},
		{"date(2020,1,'SeaTable')", "Table1", false, []interface{}{parser.ErrValue}, false},
		{"date({yText},{mText},{dNumber})", "Table2", true, []interface{}{"2022-08-29", parser.ErrValue, "2022-07-31", parser.ErrValue}, false},
		{"startOfWeek('2021-08-02')", "Table1", false, []interface{}{"2021-08-01"}, false},
		{"startOfWeek('09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"startOfWeek({Date1})", "Table1", true, []interface{}{parser.ErrValue, "2019-08-25", "2016-08-21", "2019-11-17", "2019-12-29", "2018-08-05", parser.ErrValue}, false},
		{"startOfWeek('2021-08-02', 'monday')", "Table1", false, []interface{}{"2021-08-02"}, false},
		{"quarter('2021-08-02')", "Table1", false, []interface{}{3.0}, false},
		{"quarter('09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"quarter({Date1})", "Table1", false, []interface{}{parser.ErrValue, 3.0, 3.0, 4.0, 1.0, 3.0, parser.ErrValue}, false},
		{"isodate('2021-8-2')", "Table1", false, []interface{}{"2021-08-02"}, false},
		{"isodate('09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"isodate({Date1})", "Table1", false, []interface{}{parser.ErrValue, "2019-08-26", "2016-08-24", "2019-11-18", "2020-01-02", "2018-08-08", parser.ErrValue}, false},
		{"isomonth('2021-8-2')", "Table1", false, []interface{}{"2021-08"}, false},
		{"isomonth('09322021')", "Table1", false, []interface{}{parser.ErrValue}, true},
		{"isomonth({Date1})", "Table1", true, []interface{}{parser.ErrValue, "2019-08", "2016-08", "2019-11", "2020-01", "2018-08", parser.ErrValue}, false},
		{"{Date1} + {duration}", "Table1", true, []interface{}{parser.ErrValue, "2019-08-27 00:24:40", "2016-08-25 12:22:59", "2019-11-18 13:23:00", "2020-01-02 12:23:30", "2018-08-10 00:00:00", parser.ErrValue}, false},
		{"{Date1} + second('2019-11-18 12:23:32')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 12:23:32", "2016-08-24 12:23:32", "2019-11-18 12:23:32", "2020-01-02 12:23:32", "2018-08-08 00:00:32", parser.ErrValue}, false},
		{"{Date1} - {duration}", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 00:21:20", "2016-08-23 12:23:01", "2019-11-18 11:23:00", "2020-01-02 12:22:30", "2018-08-06 00:00:00", parser.ErrValue}, false},
		{"{Date1} - second('2019-11-18 12:23:32')", "Table1", true, []interface{}{parser.ErrValue, "2019-08-26 12:22:28", "2016-08-24 12:22:28", "2019-11-18 12:22:28", "2020-01-02 12:22:28", "2018-08-07 23:59:28", parser.ErrValue}, false},
		{"DateAdd('2024-09-10',1.4,'d')", "Table1", false, []interface{}{"2024-09-11"}, false},
		{"DateAdd('2024-09-10',1.5,'d')", "Table1", false, []interface{}{"2024-09-12"}, false},
		{"DateAdd('2024-09-10',1.2,'w')", "Table1", false, []interface{}{"2024-09-18"}, false},
		{"DateAdd('2024-09-10 00:00',1.5,'h')", "Table1", false, []interface{}{"2024-09-10 01:30"}, false},
		{"DateAdd('2024-09-10 00:00:00',1.5,'m')", "Table1", false, []interface{}{"2024-09-10 00:01:30"}, false},
		{"DateAdd('2024-09-10 00:00:00',1.4,'s')", "Table1", false, []interface{}{"2024-09-10 00:00:01"}, false},
		{"DateAdd('2024-09-10 00:00:00',1.5,'s')", "Table1", false, []interface{}{"2024-09-10 00:00:02"}, false},
	}
	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable3.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckDateCase(t, &v, base)
	}

	return uuid.String()
}

func TestStatisticFormula(t *testing.T) {
	uuid := testStatisticFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testStatisticFormula(t *testing.T) string {
	list := []TestCase{
		{"average(1, 2, 3, 4, 5)", "Table1", false, []interface{}{3.0}},
		{"average({Number1},{Number2},{Number1})", "Table1", true, []interface{}{10.66666667, 4.0, 6.666666666666667, 0.0, 26.66666667, 47.8, 0.0}},
		{"count(1, '', 2, '3')", "Table1", false, []interface{}{2.0}},
		{"count({Number1}, -2, {Number2}, 0, '', 'Dtable')", "Table1", true, []interface{}{4.0, 4.0, 3.0, 2.0, 4.0, 4.0, 2.0}},
		{"counta(1, '', 2, '3')", "Table1", false, []interface{}{3.0}},
		{"counta({Number1}, -2,{Number2},0,'', 'Dtable')", "Table1", true, []interface{}{5.0, 5.0, 4.0, 3.0, 5.0, 5.0, 3.0}},
		{"countall(1, '', 2, '3')", "Table1", false, []interface{}{4.0}},
		{"countall({Number1}, -2,{Number2},0,'', 'Dtable')", "Table1", true, []interface{}{6.0, 6.0, 6.0, 6.0, 6.0, 6.0, 6.0}},
		{"countblank(1, '', 2, '3', '')", "Table1", false, []interface{}{2.0}},
		{"countblank({Number1}, -2,{Number2},0,'', 'Dtable')", "Table1", true, []interface{}{1.0, 1.0, 2.0, 3.0, 1.0, 1.0, 3.0}},
		{"max(-1, 3, 4, 2, -1)", "Table1", false, []interface{}{4.0}},
		{"max({Number1}, 2, {Number2}, 10)", "Table1", true, []interface{}{12.0, 10.0, 10.0, 10.0, 88.0, 66.66, 10.0}},
		{"min(1, 3, 4, 2, -1)", "Table1", false, []interface{}{-1.0}},
		{"min({Number1}, 2, {Number2}, 10)", "Table1", true, []interface{}{2.0, 2.0, 0.0, 0.0, -4.0, 2.0, 0.0}},
		{"large(1, 3, 2, 4, 2)", "Table1", false, []interface{}{3.0}},
		{"large({Number1}, 3, {Number2}, 4, 2)", "Table1", true, []interface{}{10.0, 4.0, 4.0, 3.0, 4.0, 10.08, 3.0}},
		{"small(1, 3, 2, 4, 2)", "Table1", false, []interface{}{2.0}},
		{"small({Number1}, 3, {Number2}, 4, 2)", "Table1", true, []interface{}{4.0, 3.0, 3.0, 0.0, 3.0, 4.0, 0.0}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable4.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}

func TestLogicalFormula(t *testing.T) {
	uuid := testLogicalFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testLogicalFormula(t *testing.T) string {
	list := []TestCase{
		{"AND(TRUE(), FALSE(), 8, 'TRUE', 0, 7)", "Table1", false, []interface{}{false}},
		{"AND(TRUE(), TRUE(), 8, 'TRUE', 0, 7)", "Table1", false, []interface{}{false}},
		{"AND(TRUE(), {guose}, 'false', 5, {Number2})", "Table1", true, []interface{}{true, true, false, false, true, true, false}},
		{"FALSE()", "Table1", false, []interface{}{false}},
		{"NOT(TRUE())", "Table1", false, []interface{}{false}},
		{"NOT(FALSE())", "Table1", false, []interface{}{true}},
		{"NOT({Number2})", "Table1", true, []interface{}{false, false, true, true, false, false, true}},
		{"OR(TRUE(), FALSE(), 8, 'true', 0, 7)", "Table1", false, []interface{}{true}},
		{"OR(FALSE(), FALSE(), FALSE(), FALSE(), FALSE(), FALSE())", "Table1", false, []interface{}{false}},
		{"OR(TRUE(), {guose}, 'false', 5, {Number2})", "Table1", true, []interface{}{true, true, true, true, true, true, true}},
		{"OR(FALSE(), {Number1}, {Number2})", "Table1", true, []interface{}{true, true, true, false, true, true, false}},
		{"TRUE()", "Table1", false, []interface{}{true}},
		{"XOR(FALSE(), FALSE(), FALSE(), FALSE(), FALSE(), FALSE())", "Table1", false, []interface{}{false}},
		{"XOR(TRUE(), FALSE(), FALSE(), FALSE(), FALSE(), FALSE())", "Table1", false, []interface{}{true}},
		{"XOR(TRUE(), FALSE(), 8, FALSE(), FALSE(), FALSE())", "Table1", false, []interface{}{false}},
		{"XOR(TRUE(), {guose}, 'false', {Number2})", "Table1", true, []interface{}{false, false, true, true, false, false, false}},
		{"IF('false', 1, 2)", "Table1", false, []interface{}{1.0}},
		{"IF(abs('str'), 1, 2)", "Table1", false, []interface{}{2.0}},
		{"IF('false', abs('str'), 2)", "Table1", false, []interface{}{parser.ErrValue}},
		{"IF({logical}, {guose}, {tianxiang})", "Table2", true, []interface{}{"小美0", "很好1", "很好2", nil}},
		{"IF({logical}, {guose}, {tianxiang})", "Table2", true, []interface{}{"小美0", "很好1", "很好2", nil}},
		{"IF({Date1},{guose}, {tianxiang})", "Table2", true, []interface{}{"小美0", "很好1", "很好2", nil}},
		{"SWITCH('20', '20', '200', '30', '300', '400')", "Table1", false, []interface{}{"200"}},
		{"SWITCH('60', '20', '200', '30', '300', '400')", "Table1", false, []interface{}{"400"}},
		{"SWITCH('20', '20', abs('str'), '30', '300', '400')", "Table1", false, []interface{}{parser.ErrValue}},
		{"SWITCH(abs('str'), '20', '200', abs('str2'), '300', '400')", "Table1", false, []interface{}{"300"}},
		{"SWITCH({logical}, {shousi}, {mianbao}, {defalut1})", "Table3", true, []interface{}{"小美0", "小美0-1", "小美2", nil}},
		{"SWITCH('111', '20', '200', '30', '300')", "Table1", false, []interface{}{""}},
		{"SWITCH('111', '111', '200', '30', '300')", "Table1", false, []interface{}{"200"}},
		{"SWITCH(111, 20, 200, 30, 300)", "Table1", false, []interface{}{""}},
		{"SWITCH(111, 111, 200, 30, 300)", "Table1", false, []interface{}{float64(200)}},
		{"IFS(1 > 2, 1, 3 > 4, 2)", "Table1", false, []interface{}{parser.ErrNotApplicable}},
		{"IFS(1 > 2, 1, 3 > 4, 2, abs('str'), 3)", "Table1", false, []interface{}{parser.ErrNotApplicable}},
		{"IFS(1 > 2, 1, 3 > 2, abs('str'))", "Table1", false, []interface{}{parser.ErrValue}},
		{"IFS(1 > 2, 1, 3 > 2, {guose})", "Table1", true, []interface{}{"小美0", "小美1", "小美2", "小美2", "小美2", "小美2", nil}},
		{`isempty("logical")`, "Table2", true, []interface{}{false, false, false, false}},
		{`isempty("Number2")`, "Table1", true, []interface{}{false, false, true, true, false, false, true}},
		{`isempty("guose")`, "Table2", true, []interface{}{false, false, false, true}},
		{`iserror({logical})`, "Table2", true, []interface{}{false, false, false, false}},
		{`iserror(100/{Number})`, "Table2", true, []interface{}{false, true, false, true}},
		{`iserror(5/0)`, "Table2", false, []interface{}{true}},
		{`iserror("hello world")`, "Table2", false, []interface{}{false}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable5.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}

func TestParseInsideContent(t *testing.T) {
	list := []struct {
		str  string
		want string
	}{
		{
			str:  `{single_select_col} = 'tag4'`,
			want: "single_select_col = tag4",
		},
		{
			str:  `like('R"','12')`,
			want: `LIKE(R",12,\)`,
		},
		{
			str:  `like('R\'"','SS')`,
			want: `LIKE(R'",SS,\)`,
		},
		{
			str:  `like('R"','12')`,
			want: `LIKE(R",12,\)`,
		},
		{
			str:  `'like(\'R\\\'\',\'ss\')'`,
			want: `like('R\'','ss')`,
		},
		{
			str:  `'R\''`,
			want: `R'`,
		},
		{
			str:  `'R"'`,
			want: `R"`,
		},
		{
			str:  `'R\\'`,
			want: `R\`,
		},
		{
			str:  `'R\"'`,
			want: `R"`,
		},
	}
	for _, l := range list {
		nd, err := parser.Parse(l.str)
		if err != nil {
			t.Fatalf("test %s err:%s", l.str, err)
		}
		if nd.Text() != l.want {
			t.Fatalf("want %s but got %s", l.want, nd.Text())
		}
	}
}

func TestFinancialFormula(t *testing.T) {
	uuid := testFinancialFormula(t)
	if uuid != "" {
		os.RemoveAll("testdata/" + uuid)
	}
}

func testFinancialFormula(t *testing.T) string {
	list := []TestCase{
		{"CNY(-100)", "Table1", false, []interface{}{"壹佰元整"}},
		{"CNY(105)", "Table1", false, []interface{}{"壹佰零伍元整"}},
		{"CNY(12.12)", "Table1", false, []interface{}{"壹拾贰元壹角贰分"}},
		{"CNY(-12.12)", "Table1", false, []interface{}{"壹拾贰元壹角贰分"}},
		{"CNY(123.123)", "Table1", false, []interface{}{"壹佰贰拾叁元壹角贰分"}},
		{"CNY(-123.123)", "Table1", false, []interface{}{"壹佰贰拾叁元壹角贰分"}},
		{"CNY(0)", "Table1", false, []interface{}{"零元整"}},
		{"CNY(1.01)", "Table1", false, []interface{}{"壹元零壹分"}},
		{"CNY(1000000.1)", "Table1", false, []interface{}{"壹佰万元壹角"}},
		{"CNY(1.1)", "Table1", false, []interface{}{"壹元壹角"}},
		{"CNY(0.1)", "Table1", false, []interface{}{"壹角"}},
		{"CNY(1)", "Table1", false, []interface{}{"壹元整"}},
		{"CNY(0.01)", "Table1", false, []interface{}{"壹分"}},
		{"CNY(0.0001)", "Table1", false, []interface{}{"零元整"}},
		{"CNY(999000000000000)", "Table1", false, []interface{}{"玖佰玖拾玖兆元整"}},
		{"CNY(999900000000000)", "Table1", false, []interface{}{"玖佰玖拾玖兆玖仟亿元整"}},
	}

	uuid, _ := uuid2.NewUUID()
	base, err := initBase(uuid.String(), "./testdata/dtable5.json")
	if err != nil {
		t.Errorf("failed to init base: %v", err)
		t.FailNow()
	}
	defer base.Close(false)

	for _, v := range list {
		runAndCheckCase(t, &v, base)
	}

	return uuid.String()
}
