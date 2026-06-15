package parser

import (
	"bytes"
	"os"
	"testing"

	"github.com/seafileltd/sea-db/engine/lexer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

type TestCase struct {
	in  string
	out interface{}
}

func TestMain(m *testing.M) {
	code := m.Run()
	os.Exit(code)
}

func TestParse(t *testing.T) {
	table := []TestCase{
		{"abs(-2)", nil},
		{"add(1,2)", nil},
		{"add(-1,2)", nil},
		{"ceiling(3.5)", nil},
		{"ceiling(4,1.5)", nil},
		{"divide(2,3)", nil},
		{"E", nil},
		{"EQUAL(1,2)", nil},
		{"EVEN(3)", nil},
		{"EXP(1)", nil},
		{"floor(4,1.5)", nil},
		{"floor(3.5)", nil},
		{"greater(2,3)", nil},
		{"greatereq(3,2)", nil},
		{"INT(3.2)", nil},
		{"LESSTHAN(2,3)", nil},
		{"LESSTHANEQ(2,3)", nil},
		{"LG(100)", nil},
		{"LN(E)", nil},
		{"LOG(100)", nil},
		{"LOG(8,2)", nil},
		{"MOD(2,3)", nil},
		{"MULTIPLY(2,3)", nil},
		{"ODD(2.3)", nil},
		{"PI", nil},
		{"POWER(3,2)", nil},
		{"ROUND(3.1415923)", nil},
		{"ROUND(3.1415923,3)", nil},
		{"ROUND(3.1415923,-3)", nil},
		{"ROUNDDOWN(3.1415923)", nil},
		{"ROUNDDOWN(3.1415923,3)", nil},
		{"ROUNDDOWN(3.1415923,-3)", nil},
		{"ROUNDUP(3.1415923)", nil},
		{"ROUNDUP(3.1415923,3)", nil},
		{"ROUNDUP(3.1415923,-3)", nil},
		{"SIGN(-2)", nil},
		{"SUBTRACT(2,3)", nil},
		{"SUM(1,2,3)", nil},
		{"UNEQUAL(1,2)", nil},
		{"CONCATENATE('Sea','Table')", nil},
		{"EXACT('SeaTable','SeaTable')", nil},
		{"FIND('sea','SeaTable',1)", nil},
		{"LEN('SeaTable')", nil},
		{"LEFT('SeaTable', 3)", nil},
		{"LOWER('SeaTable')", nil},
		{"MID('SeaTable is very good.', 1, 8)", nil},
		{"REPLACE('SeaTable is very good.', 1, 8, 'seafile')", nil},
		{"REPT('Sea', 3)", nil},
		{"RIGHT('SeaTable is very good.', 5)", nil},
		{"SEARCH('sea', 'SeaTable', 1)", nil},
		{"SUBSTITUTE('SeaTableTable', 'Table', 'file', 0)", nil},
		{"T('123')", nil},
		{"T(123)", nil},
		{"text(123)", nil},
		{"text(123, 'dollar')", nil},
		{"TRIM(' SeaTable ')", nil},
		{"UPPER('SeaTable')", nil},
		{"VALUE('123')", nil},
		{"dateAdd('2020-02-03',2,'year')", nil},
		{"dateAdd('2020-02-03',-2,'year')", nil},
		{"dateDif('2020-01-01','2020-01-02')", nil},
		{"dateDif('2020-01-01','2020-01-02', 'S')", nil},
		{"DAY('2020-01-03')", nil},
		{"DAYS('2020-01-01','2020-02-03')", nil},
		{"eomonth('2020-01-01',-1)", nil},
		{"hour('2020-02-14 13:14:52')", nil},
		{"hours('2020-02-14 13:14','2020-02-14 15:14')", nil},
		{"MINUTE('2020-02-14 13:14:52')", nil},
		{"MONTH('2020-02-14 13:14:52')", nil},
		{"MONTHS('2020-02-14 13:14','2020-02-14 15:14')", nil},
		{"NETWORKDAYS('2020-01-01','2020-01-07','2020-01-01')", nil},
		{"NOW()", nil},
		{"SECOND('2020-02-14 13:14:52')", nil},
		{"TODAY()", nil},
		{"WEEKDAY('2020-01-01', 'Monday')", nil},
		{"WEEKNUM('2020-01-13', 'Monday')", nil},
		{"YEAR('2020-01-01')", nil},
		{"AVERAGE(1,2,3,4,5)", nil},
		{"COUNT(1,'',2,'3')", nil},
		{"COUNTA(1,'',2,'3')", nil},
		{"COUNTALL(1,'',2,3)", nil},
		{"COUNTBLANK(1,'',2,3,'')", nil},
		{"MAX(1,3,4,2,-1)", nil},
		{"MIN(1,3,4,2,-1)", nil},
		{"LARGE(1,2,3,4,2)", nil},
		{"SMALL(1,2,3,4,2)", nil},
		{"AND(1,'',2)", nil},
		{"FALSE()", nil},
		{"IF(1>2,1,2)", nil},
		{"IFS(1>2,1,2>1,2)", nil},
		{"NOT(true())", nil},
		{"OR(1,'',false())", nil},
		{"TRUE()", nil},
		{"XOR(1,false())", nil},
		{"SWITCH(INT(68/10),6,'so so',7,'good','failed')", nil},
		{"SWITCH(INT(68/10),6,'so so',7,'good',8,'nice',9,'excellent','failed')", nil},
		{"{column3}='Cleaning'", nil},
		{".123+123", nil},
		{".123+.123", nil},
		{".123-123", nil},
		{".123--123", nil},
		{".123/123", nil},
		{".123/.123", nil},
		{"'123'&'123'", nil},
		{"{Date Detial}", nil},
		{"name", nil},
		{"Table1.name", nil},
		{"`name`", nil},
		{"2 * 1", nil},
		{"mid({身份证号}, 17, 1)", nil}, // utf8 white space
		{"mid({身份证号}, 17, 1)", nil},
		{"iserror('hello-world')", nil},
		{`concatenate('a', "\n", 'b')`, nil}, // \n inside a string literal is parsed as a newline
	}

	for _, v := range table {
		lex := lexer.New(v.in, scan)
		myLex := &Lexer{lex, bytes.Buffer{}}
		myLex.Start()
		out := yyParse(myLex, nil)
		if out != v.out {
			t.Errorf("failed to assert %d != %d, statement: %s", out, v.out, v.in)
		}
	}

	for _, v := range table {
		_, err := Parse(v.in)
		if err != nil {
			t.Errorf("failed to parse sql statemnt: %v", err)
		}
	}
}

func TestConditionParse(t *testing.T) {
	table := []TestCase{
		{"hasanyof('single_col','stag1', 'stag2')", nil},
		{"{num_col} > 5", nil},
		{"and(and(dateDif('2022-12-02',{date_col}) >= 0, dateDif('2022-12-03',{date_col}) < 0), isempty('date_col') = true, isempty('date_col') = false)", nil},
		{"and(dateDif('2022-12-01',{date_col}) > 0, and(dateDif('2022-12-31',{date_col}) <= 0, isempty('date_col') = false))", nil},
		{"and(isempty('duration_col') = true, isempty('duration_col') = false)", nil},
		{"and({duration_col} = 48000," +
			"{duration_col} <= 540000," +
			"{duration_col} >= 1140000," +
			"{duration_col} <> 0," +
			"{duration_col} > 60)", nil},
		{"and({num_col} <> 0, {num_col} <= 90, {num_col} <> 100)", nil},
		{"or(like('text_col','%test%')," +
			"isempty('text_col') = false," +
			"{text_col} = 'testText')", nil},
		{"or({single_col} = 'stag1'," +
			"{single_col} <> 'stag2'," +
			"hasanyof('single_col','stag3', 'stag4')," +
			"isempty('single_col') = false," +
			"isempty('single_col') = true)", nil},
		{"or(hasanyof('multi_col','tag1', 'tag2')," +
			"hasallof('multi_col','tag2', 'tag3')," +
			"hasnoneof('multi_col','tag3', 'tag2')," +
			"isexactly('multi_col', 'tag1', 'tag3')," +
			"isempty('multi_col') = true," +
			"isempty('multi_col') = false)", nil},
		{"or(isempty('file_col') = true, isempty('file_col') = false)", nil},
		{"and(like('url_col','%www%')," +
			"notlike('url_col','%qqq%'), " +
			"{url_col} <> 'test')", nil},
		{"or({checkBox_col} = true," +
			"or({checkBox_col} = 'false', isempty('checkBox_col') = true))", nil},
		{"or({rate_col} = 4," +
			"{rate_col} < 5," +
			"{rate_col} >= 1," +
			"isempty('rate_col') = false)", nil},
		{"or({rate_col} = 4," +
			"{rate_col} < 5," +
			"{rate_col} >= 1," +
			"isempty('rate_col') = false)", nil},
		{"Or(hasanyof('linkT1DisplaySingle','stag1', 'stag3')," +
			"isempty('linkT1DisplaySingle') = false, " +
			"hasnoneof('linkT1DisplaySingle','stag4'))", nil},
		{"or(isempty('linkT1Display_date_col') = false, " +
			"and(dateDif('2022-12-01',{linkT1Display_date_col}) <= 0, isempty('linkT1Display_date_col') = false)," +
			"and(dateDif('2022-12-03',{linkT1Display_date_col}) >= 0, dateDif('2022-12-04',{linkT1Display_date_col}) < 0), " +
			"dateDif('2022-12-30',{linkT1Display_date_col}) > 0)", nil},
		{"and({linkT1Display_num_col} <> 0," +
			"isempty('linkT1Display_num_col') = false, " +
			"{linkT1Display_num_col} <= 99)", nil},
		{"AND({linkT1Display_num_formula} <= 100, {linkT1Display_num_formula} <> 0)", nil},
		{"and({linkT1Display_multi_formula} = '链接的display为{multi_col}公式'," +
			"like('linkT1Display_multi_formula', '%test%'))", nil},
		{"and(isempty('text_result_formula') = false, {text_result_formula} <> 'text')", nil},
		{"and(hasanyof('multi_lf','tag1', 'tag3'), isempty('multi_lf') = false)", nil},
	}

	for _, v := range table {
		lex := lexer.New(v.in, scan)
		myLex := &Lexer{lex, bytes.Buffer{}}
		myLex.Start()
		out := yyParse(myLex, nil)
		if out != v.out {
			t.Errorf("failed to assert %d != %d, statement: %s", out, v.out, v.in)
		}
	}

	for _, v := range table {
		_, err := Parse(v.in)
		if err != nil {
			t.Errorf("failed to parse sql statemnt: %v", err)
		}
	}
}

func TestDateFunctionSQLCheck(t *testing.T) {
	table := []struct {
		in   string
		kind sqltypes.Kind
	}{
		{"hour(now())", sqltypes.KindFloat64},
		{"hours(now(),now())", sqltypes.KindFloat64},
	}

	for _, v := range table {
		expr, err := Parse(v.in)
		if err != nil {
			t.Fatalf("failed to parse formula %q: %v", v.in, err)
		}
		kind, err := expr.SQLCheck(&SQLCheckBinding{})
		if err != nil {
			t.Fatalf("failed to check formula %q: %v", v.in, err)
		}
		if kind != v.kind {
			t.Errorf("formula %q: expected kind %v, got %v", v.in, v.kind, kind)
		}
	}
}

func TestDateFunctionSQLCheckCachesConstTime(t *testing.T) {
	table := []struct {
		in    string
		check func(*testing.T, ExprNode)
	}{
		{"dateadd('2022-12-01', 1, 'days')", func(t *testing.T, expr ExprNode) {
			if expr.(*DateAddExpr).v == nil {
				t.Fatal("expected DATEADD time value to be cached")
			}
		}},
		{"datedif('2022-12-01', '2022-12-03')", func(t *testing.T, expr ExprNode) {
			dateDifExpr := expr.(*DateDifExpr)
			if dateDifExpr.startTime == nil || dateDifExpr.endTime == nil {
				t.Fatal("expected DATEDIF time values to be cached")
			}
		}},
		{"day('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*DayExpr).v == nil {
				t.Fatal("expected DAY time value to be cached")
			}
		}},
		{"days('2022-12-01', '2022-12-03')", func(t *testing.T, expr ExprNode) {
			daysExpr := expr.(*DaysExpr)
			if daysExpr.startTime == nil || daysExpr.endTime == nil {
				t.Fatal("expected DAYS time values to be cached")
			}
		}},
		{"eomonth('2022-12-01', 1)", func(t *testing.T, expr ExprNode) {
			if expr.(*EoMonthExpr).start == nil {
				t.Fatal("expected EOMONTH time value to be cached")
			}
		}},
		{"hour('2022-12-01 01:02:03')", func(t *testing.T, expr ExprNode) {
			if expr.(*HourExpr).v == nil {
				t.Fatal("expected HOUR time value to be cached")
			}
		}},
		{"hours('2022-12-01 01:00:00', '2022-12-01 03:00:00')", func(t *testing.T, expr ExprNode) {
			hoursExpr := expr.(*HoursExpr)
			if hoursExpr.startTime == nil || hoursExpr.endTime == nil {
				t.Fatal("expected HOURS time values to be cached")
			}
		}},
		{"minute('2022-12-01 01:02:03')", func(t *testing.T, expr ExprNode) {
			if expr.(*MinuteExpr).v == nil {
				t.Fatal("expected MINUTE time value to be cached")
			}
		}},
		{"month('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*MonthExpr).v == nil {
				t.Fatal("expected MONTH time value to be cached")
			}
		}},
		{"months('2022-12-01', '2023-01-01')", func(t *testing.T, expr ExprNode) {
			monthsExpr := expr.(*MonthsExpr)
			if monthsExpr.startTime == nil || monthsExpr.endTime == nil {
				t.Fatal("expected MONTHS time values to be cached")
			}
		}},
		{"networkdays('2022-12-01', '2022-12-03')", func(t *testing.T, expr ExprNode) {
			networkDaysExpr := expr.(*NetWorkDaysExpr)
			if networkDaysExpr.startTime == nil || networkDaysExpr.endTime == nil {
				t.Fatal("expected NETWORKDAYS time values to be cached")
			}
		}},
		{"second('2022-12-01 01:02:03')", func(t *testing.T, expr ExprNode) {
			if expr.(*SecondExpr).v == nil {
				t.Fatal("expected SECOND time value to be cached")
			}
		}},
		{"weekday('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*WeekDayExpr).v == nil {
				t.Fatal("expected WEEKDAY time value to be cached")
			}
		}},
		{"weeknum('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*WeekNumExpr).v == nil {
				t.Fatal("expected WEEKNUM time value to be cached")
			}
		}},
		{"year('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*YearExpr).v == nil {
				t.Fatal("expected YEAR time value to be cached")
			}
		}},
		{"startofweek('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*StartOfWeekExpr).v == nil {
				t.Fatal("expected STARTOFWEEK time value to be cached")
			}
		}},
		{"quarter('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*QuarterExpr).v == nil {
				t.Fatal("expected QUARTER time value to be cached")
			}
		}},
		{"isodate('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*ISODateExpr).v == nil {
				t.Fatal("expected ISODATE time value to be cached")
			}
		}},
		{"isoweeknum('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*ISOWeekNumExpr).v == nil {
				t.Fatal("expected ISOWEEKNUM time value to be cached")
			}
		}},
		{"isomonth('2022-12-01')", func(t *testing.T, expr ExprNode) {
			if expr.(*ISOMonthExpr).v == nil {
				t.Fatal("expected ISOMONTH time value to be cached")
			}
		}},
	}

	for _, v := range table {
		expr, err := Parse(v.in)
		if err != nil {
			t.Fatalf("failed to parse formula %q: %v", v.in, err)
		}
		_, err = expr.SQLCheck(&SQLCheckBinding{})
		if err != nil {
			t.Fatalf("failed to check formula %q: %v", v.in, err)
		}
		v.check(t, expr)
	}
}
