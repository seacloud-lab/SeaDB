package parser

import (
	"bytes"
	"math"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

func convertTime(value interface{}) (sqltypes.Time, error) {
	var t sqltypes.Time
	var err error

	switch v := value.(type) {
	case sqltypes.Time:
		return v, err
	case string:
		val, err := time.ParseInLocation(time.RFC3339Nano, v, time.Local)
		if err == nil {
			return sqltypes.Time{Time: val}, nil
		}
		val, err = utils.ParseTime(v)
		if err != nil {
			return sqltypes.Time{Time: val}, ErrValue
		}
		return sqltypes.Time{Time: val}, nil
	case *sqltypes.SQLSlice:
		_, displayValue := getDisplayValue(value)
		return convertTime(displayValue)
	}

	return t, ErrValue
}

type DateExpr struct {
	Year  ExprNode
	Month ExprNode
	Day   ExprNode
}

func (expr *DateExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Year.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Month.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Day.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *DateExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Year.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Month.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Day.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindTime, nil
}

func (expr *DateExpr) Text() string {
	return "DATE(" + expr.Year.Text() + "," + expr.Month.Text() + "," + expr.Day.Text() + ")"
}

func (expr *DateExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := CastToTimestamp(Tr("MAKE_DATE",
		CastToInteger(expr.Year),
		CastToInteger(expr.Month),
		CastToInteger(expr.Day),
	))
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindTime, nil
}

func (expr *DateExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	k1, v1, err := expr.Year.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	var y, m, d float64
	if k1 == sqltypes.KindFloat64 {
		y, err = convertNumber(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		y, err = convertNumberNotNull(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	}

	k2, v2, err := expr.Month.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if k2 == sqltypes.KindFloat64 {
		m, err = convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		m, err = convertNumberNotNull(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	}

	k3, v3, err := expr.Day.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if k3 == sqltypes.KindFloat64 {
		d, err = convertNumber(v3)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		d, err = convertNumberNotNull(v3)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	}

	t := sqltypes.NewDate(time.Date(int(y), time.Month(m), int(d), 0, 0, 0, 0, time.Local))

	return sqltypes.KindTime, t, nil
}

func (expr *DateExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Year != nil {
		expr.Year.Walk(walker)
	}
	if expr.Month != nil {
		expr.Month.Walk(walker)
	}
	if expr.Day != nil {
		expr.Day.Walk(walker)
	}
}

func (expr *DateExpr) CalcResultInfo() ResultInfo {
	yRes := expr.Year.CalcResultInfo()
	mRes := expr.Month.CalcResultInfo()
	dRes := expr.Month.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(append(yRes.OperatedColumns, mRes.OperatedColumns...), dRes.OperatedColumns...),
		ResultType:      ResultTypeDate,
	}
}

type DateAddExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v     *sqltypes.Time
	Count ExprNode
	Unit  ExprNode

	canUseDuckDb bool
}

func (expr *DateAddExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	if expr.Count != nil {
		err = expr.Count.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
		if v, ok := expr.Count.(*ValueExpr); ok {
			f, err := convertNumber(v.V)
			if err != nil {
				return err
			}
			// if don't contains fractional part, we can use duckDB
			expr.canUseDuckDb = f == math.Floor(f)
		} else {
			expr.canUseDuckDb = false
		}
	}
	if expr.Unit != nil {
		err = expr.Unit.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *DateAddExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Count != nil {
		_, err = expr.Count.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	if expr.Unit != nil {
		_, err = expr.Unit.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}

	return sqltypes.KindTime, nil
}

func (expr *DateAddExpr) Text() string {
	if expr.Count == nil {
		return "DATEADD(" + expr.V.Text() + ")"
	} else if expr.Unit == nil {
		return "DATEADD(" + expr.V.Text() + "," + expr.Count.Text() + "," + ")"
	}
	return "DATEADD(" + expr.V.Text() + "," + expr.Count.Text() + "," + expr.Unit.Text() + ")"
}

func (expr *DateAddExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if !expr.canUseDuckDb {
		return sqltypes.KindError, ErrNotSupported
	}
	if expr.Count == nil || expr.Unit == nil {
		kind, err := CastToTimestamp(expr.V).Translate(info, buf)
		if err != nil {
			return kind, err
		}
		return sqltypes.KindTime, nil
	}

	e, ok := expr.Unit.(*ValueExpr)
	if !ok {
		return sqltypes.KindError, ErrNotSupported
	}

	t := CastToTimestamp(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		kind, err := CastToTimestamp(expr.V).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(" + ")
		switch e.V {
		case "years":
			b.WriteString("INTERVAL 1 YEAR * ")
		case "months":
			b.WriteString("INTERVAL 1 MONTH * ")
		case "weeks":
			b.WriteString("INTERVAL 1 DAY * 7 * ")
		case "days":
			b.WriteString("INTERVAL 1 DAY * ")
		case "hours":
			b.WriteString("INTERVAL 1 HOUR * ")
		case "minutes":
			b.WriteString("INTERVAL 1 MINUTE * ")
		case "seconds":
			b.WriteString("INTERVAL 1 SECOND * ")
		default:
			return sqltypes.KindError, ErrNotSupported
		}
		kind, err = CastToInteger(expr.Count).Translate(i, b)
		if err != nil {
			return kind, err
		}
		return sqltypes.KindTime, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindTime, nil
}

func (expr *DateAddExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v1, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		t, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	count := 0.0
	unit := ""
	if expr.Count != nil {
		_, v2, err := expr.Count.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		count, err = convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	}
	if count == 0 {
		return sqltypes.KindTime, t, nil
	}

	if expr.Unit != nil {
		_, v3, err := expr.Unit.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		unit, _ = v3.(string)
	}
	if unit == "" {
		return sqltypes.KindTime, t, nil
	}

	intPart := int(math.Floor(count))
	fracPart := count - float64(intPart)

	switch unit {
	case "years", "year", "y":
		newT := SqlDateAdd(t, int(count), 0, 0)
		return sqltypes.KindTime, newT, nil
	case "months", "month", "M":
		newT := SqlDateAdd(t, 0, int(count), 0)
		return sqltypes.KindTime, newT, nil
	case "weeks", "week", "w":
		newT := t.AddDate(0, 0, int(intPart)*7)
		newT = newT.AddDate(0, 0, int(math.Round(fracPart*7)))
		return sqltypes.KindTime, newT, nil
	case "days", "day", "d":
		newT := t.AddDate(0, 0, int(math.Round(count)))
		return sqltypes.KindTime, newT, nil
	case "hours", "hour", "h":
		newT := t.Add(time.Duration(intPart) * time.Hour)
		newT = newT.Add(time.Duration(int(math.Round(fracPart*60))) * time.Minute)
		return sqltypes.KindTime, newT, nil
	case "minutes", "minute", "m":
		newT := t.Add(time.Duration(intPart) * time.Minute)
		newT = newT.Add(time.Duration(int(math.Round(fracPart*60))) * time.Second)
		return sqltypes.KindTime, newT, nil
	case "seconds", "second", "s":
		newT := t.Add(time.Duration(int(math.Round(count))) * time.Second)
		return sqltypes.KindTime, newT, nil
	}

	return sqltypes.KindError, nil, ErrValue
}

func (expr *DateAddExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
	if expr.Unit != nil {
		expr.Unit.Walk(walker)
	}
}

func (expr *DateAddExpr) CalcResultInfo() ResultInfo {
	vRes := expr.V.CalcResultInfo()
	cRes := expr.Count.CalcResultInfo()
	uRes := expr.Unit.CalcResultInfo()
	var format string
	if len(vRes.InheritedColumnData) > 0 {
		format, _ = vRes.InheritedColumnData["format"].(string)
	}
	if format == "" {
		format = "YYYY-MM-DD"
	}
	return ResultInfo{
		OperatedColumns: append(append(vRes.OperatedColumns, cRes.OperatedColumns...), uRes.OperatedColumns...),
		ResultType:      ResultTypeDate,
		InheritedColumnData: map[string]any{
			"format": format,
		},
	}
}

type DateDifExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	startTime *sqltypes.Time
	End       ExprNode
	// cache converted time value if End is a time string.
	endTime *sqltypes.Time
	Unit    ExprNode
}

func (expr *DateDifExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}

	valueExpr, ok := expr.Start.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.startTime = &t
	}

	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok = expr.End.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.endTime = &t
	}
	if expr.Unit != nil {
		err := expr.Unit.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *DateDifExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.End.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Unit != nil {
		_, err := expr.Unit.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DateDifExpr) Text() string {
	if expr.Unit == nil {
		return "DATEDIF(" + expr.Start.Text() + "," + expr.End.Text() + ")"
	}
	return "DATEDIF(" + expr.Start.Text() + "," + expr.End.Text() + "," + expr.Unit.Text() + ")"
}

func (expr *DateDifExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	unit := "S"
	if expr.Unit != nil {
		e, ok := expr.Unit.(*ValueExpr)
		if !ok {
			return sqltypes.KindError, ErrNotSupported
		}
		switch e.V {
		case "S", "Y", "M", "D":
			unit, _ = e.V.(string)
		default:
			return sqltypes.KindError, ErrNotSupported
		}
	}

	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("DATE_SUB(")
		switch unit {
		case "S":
			b.WriteString("'SECOND'")
		case "Y":
			b.WriteString("'YEAR'")
		case "M":
			b.WriteString("'MONTH'")
		case "D":
			b.WriteString("'DAY'")
		default:
			return sqltypes.KindError, ErrNotSupported
		}
		b.WriteString(", ")
		kind, err := CastToTimestamp(expr.Start).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = CastToTimestamp(expr.End).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(")")
		return sqltypes.KindFloat64, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DateDifExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	unit := ""
	if expr.Unit != nil {
		_, v3, err := expr.Unit.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		str, err := convertStringNotNull(v3)
		if err != nil {
			return sqltypes.KindError, nil, ErrValue
		}
		if str != "S" && str != "Y" && str != "M" && str != "D" && str != "YD" && str != "YM" && str != "MD" {
			return sqltypes.KindError, nil, ErrValue
		}
		unit = str
	} else {
		unit = "S"
	}
	var t1 sqltypes.Time
	var t2 sqltypes.Time
	if expr.startTime == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		t1, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t1 = *expr.startTime
	}

	if expr.endTime == nil {
		_, v2, err := expr.End.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		t2, err = convertTime(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t2 = *expr.endTime
	}

	dif, err := diffDates(t1, t2, unit)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return sqltypes.KindFloat64, float64(dif), nil
}

func diffDates(t1, t2 sqltypes.Time, unit string) (int, error) {
	isPositive := true
	if t2.Unix() < t1.Unix() {
		isPositive = false
		t1, t2 = t2, t1
	}
	switch unit {
	case "S":
		v := t2.Unix() - t1.Unix()
		if isPositive {
			return int(v), nil
		}
		return -int(v), nil
	case "Y":
		y1, m1, d1 := t1.Date()
		y2, m2, d2 := t2.Date()
		yearInterval := y2 - y1
		if m2 < m1 || m1 == m2 && d2 < d1 {
			yearInterval--
		}
		if isPositive {
			return yearInterval, nil
		}
		return -yearInterval, nil
	case "M":
		y1, m1, d1 := t1.Date()
		y2, m2, d2 := t2.Date()

		yearInterval := y2 - y1
		if m2 < m1 || m1 == m2 && d2 < d1 {
			yearInterval--
		}
		monthInterval := m2 + 12 - m1
		if d2 < d1 {
			monthInterval--
		}
		monthInterval %= 12
		month := yearInterval*12 + int(monthInterval)
		if isPositive {
			return month, nil
		}
		return -month, nil
	case "D":
		// Ignore hours,minutes and seconds.
		y1, m1, d1 := t1.Date()
		y2, m2, d2 := t2.Date()
		t1 = sqltypes.Time{Time: time.Date(y1, m1, d1, 0, 0, 0, 0, t1.Location())}
		t2 = sqltypes.Time{Time: time.Date(y2, m2, d2, 0, 0, 0, 0, t2.Location())}
		day := int(t2.Sub(t1).Hours() / 24)
		if int(t2.Sub(t1).Milliseconds())%86400000 > int(86400000-t1.Unix()%86400000) {
			day++
		}
		if isPositive {
			return day, nil
		}
		return -day, nil
	case "YD":
		// Ignore years.
		_, m1, d1 := t1.Date()
		y2, m2, _ := t2.Date()
		if m2 < m1 {
			t1 = sqltypes.Time{Time: time.Date(y2-1, m1, d1, 0, 0, 0, 0, t1.Location())}
		} else {
			t1 = sqltypes.Time{Time: time.Date(y2, m1, d1, 0, 0, 0, 0, t1.Location())}
		}

		day := int(t2.Sub(t1).Hours() / 24)
		if int(t2.Sub(t1).Milliseconds())%86400000 > int(86400000-t1.Unix()%86400000) {
			day++
		}
		if isPositive {
			return day, nil
		}
		return -day, nil
	case "YM":
		// Ignore years and days.
		_, m1, d1 := t1.Date()
		_, m2, d2 := t2.Date()
		if m2 < m1 {
			m2 = m2 + 12
		} else if m2 == m1 {
			return 0, nil
		}
		month := m2 - m1
		if d2 < d1 {
			month--
		}
		if isPositive {
			return int(month), nil
		}
		return -int(month), nil
	case "MD":
		// Ignore years and months.
		_, _, d1 := t1.Date()
		y2, m2, d2 := t2.Date()
		if d2 >= d1 {
			if isPositive {
				return d2 - d1, nil
			}
			return d1 - d2, nil
		}
		if m2 == 1 {
			t1 = sqltypes.Time{Time: time.Date(y2-1, 12, d1, 0, 0, 0, 0, t1.Location())}
		} else {
			t1 = sqltypes.Time{Time: time.Date(y2, m2-1, d1, 0, 0, 0, 0, t1.Location())}
		}

		day := int(t2.Sub(t1).Hours() / 24)
		if int(t2.Sub(t1).Milliseconds())%86400000 > int(86400000-t1.Unix()%86400000) {
			day++
		}
		if isPositive {
			return day, nil
		}
		return -day, nil
	}

	return 0, ErrValue
}

func (expr *DateDifExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.End != nil {
		expr.End.Walk(walker)
	}
	if expr.Unit != nil {
		expr.Unit.Walk(walker)
	}
}

func (expr *DateDifExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	eRes := expr.End.CalcResultInfo()
	uRes := expr.Unit.CalcResultInfo()
	return ResultInfo{
		OperatedColumns: append(append(sRes.OperatedColumns, eRes.OperatedColumns...), uRes.OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type DayExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *DayExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *DayExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DayExpr) Text() string {
	return "DAY(" + expr.V.Text() + ")"
}

func (expr *DayExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("DAY", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DayExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	day := t.Day()
	return sqltypes.KindFloat64, float64(day), nil
}

func (expr *DayExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *DayExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type DaysExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	startTime *sqltypes.Time
	End       ExprNode
	// cache converted time value if End is a time string.
	endTime *sqltypes.Time
}

func (expr *DaysExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok := expr.Start.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.startTime = &t
	}

	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok = expr.End.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.endTime = &t
	}
	return nil
}

func (expr *DaysExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.End.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DaysExpr) Text() string {
	return "DAYS(" + expr.Start.Text() + "," + expr.End.Text() + ")"
}

func (expr *DaysExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("DATE_SUB('DAY', ")
		kind, err := CastToTimestamp(expr.Start).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = CastToTimestamp(expr.End).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(")")
		return sqltypes.KindFloat64, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DaysExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t1, t2 sqltypes.Time
	if expr.startTime == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t1, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t1 = *expr.startTime
	}
	if expr.endTime == nil {
		_, v2, err := expr.End.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t2, err = convertTime(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t2 = *expr.endTime
	}

	day := int(t2.Sub(t1).Hours() / 24)

	return sqltypes.KindFloat64, float64(day), nil
}

func (expr *DaysExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.End != nil {
		expr.End.Walk(walker)
	}
}

func (expr *DaysExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	eRes := expr.End.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(sRes.OperatedColumns, eRes.OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type EoMonthExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	start  *sqltypes.Time
	Months ExprNode
}

func (expr *EoMonthExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.Start.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		var t sqltypes.Time
		t, err = convertTime(value)
		if err != nil {
			return err
		}
		expr.start = &t
	}
	err = expr.Months.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *EoMonthExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Months.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindTime, nil
}

func (expr *EoMonthExpr) Text() string {
	return "EOMONTH(" + expr.Start.Text() + "," + expr.Months.Text() + ")"
}

func (expr *EoMonthExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := CastToTimestamp(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("LAST_DAY(")
		kind, err := CastToTimestamp(expr.Start).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString("+ INTERVAL 1 MONTH * ")
		kind, err = CastToInteger(expr.Months).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(")")
		return sqltypes.KindTime, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindTime, nil
}

func (expr *EoMonthExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.start == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.start
	}

	_, v2, err := expr.Months.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	y, m, _ := t.Date()

	m = m + time.Month(n) + 1
	newT := sqltypes.NewDate(time.Date(y, m, 0, 0, 0, 0, 0, t.Location()))

	return sqltypes.KindTime, newT, nil
}

func (expr *EoMonthExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.Months != nil {
		expr.Months.Walk(walker)
	}
}

func (expr *EoMonthExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	mRes := expr.Months.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(sRes.OperatedColumns, mRes.OperatedColumns...),
		ResultType:      ResultTypeDate,
	}
}

type HourExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *HourExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *HourExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindTime, nil
}

func (expr *HourExpr) Text() string {
	return "HOUR(" + expr.V.Text() + ")"
}

func (expr *HourExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("HOUR", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *HourExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	hour := t.Hour()

	return sqltypes.KindFloat64, float64(hour), nil
}

func (expr *HourExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *HourExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type HoursExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	startTime *sqltypes.Time
	End       ExprNode
	// cache converted time value if End is a time string.
	endTime *sqltypes.Time
}

func (expr *HoursExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok := expr.Start.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.startTime = &t
	}
	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok = expr.End.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.endTime = &t
	}
	return nil
}

func (expr *HoursExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.End.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *HoursExpr) Text() string {
	return "HOURS(" + expr.Start.Text() + "," + expr.End.Text() + ")"
}

func (expr *HoursExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("DATE_SUB('HOUR', ")
		kind, err := CastToTimestamp(expr.Start).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = CastToTimestamp(expr.End).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(")")
		return sqltypes.KindFloat64, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *HoursExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t1, t2 sqltypes.Time
	if expr.startTime == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t1, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t1 = *expr.startTime
	}
	if expr.endTime == nil {
		_, v2, err := expr.End.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t2, err = convertTime(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t2 = *expr.endTime
	}

	hours := int(t2.Sub(t1).Hours())

	return sqltypes.KindFloat64, float64(hours), nil
}

func (expr *HoursExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.End != nil {
		expr.End.Walk(walker)
	}
}

func (expr *HoursExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	eRes := expr.End.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(sRes.OperatedColumns, eRes.OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type MinuteExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *MinuteExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *MinuteExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MinuteExpr) Text() string {
	return "MINUTE(" + expr.V.Text() + ")"
}

func (expr *MinuteExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("MINUTE", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MinuteExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	minute := t.Minute()

	return sqltypes.KindFloat64, float64(minute), nil
}

func (expr *MinuteExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *MinuteExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type MonthExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *MonthExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *MonthExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MonthExpr) Text() string {
	return "MONTH(" + expr.V.Text() + ")"
}

func (expr *MonthExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("MONTH", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MonthExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}
	month := t.Month()

	return sqltypes.KindFloat64, float64(month), nil
}

func (expr *MonthExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *MonthExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type MonthsExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	startTime *sqltypes.Time
	End       ExprNode
	// cache converted time value if End is a time string.
	endTime *sqltypes.Time
}

func (expr *MonthsExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok := expr.Start.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.startTime = &t
	}
	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok = expr.End.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.endTime = &t
	}
	return nil
}

func (expr *MonthsExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.End.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MonthsExpr) Text() string {
	return "MONTHS(" + expr.Start.Text() + "," + expr.End.Text() + ")"
}

func (expr *MonthsExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("DATE_SUB('MONTH', ")
		kind, err := CastToTimestamp(expr.Start).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = CastToTimestamp(expr.End).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(")")
		return sqltypes.KindFloat64, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MonthsExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t1, t2 sqltypes.Time
	if expr.startTime == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t1, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t1 = *expr.startTime
	}
	if expr.endTime == nil {
		_, v2, err := expr.End.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t2, err = convertTime(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t2 = *expr.endTime
	}
	month, _ := diffDates(t1, t2, "M")

	return sqltypes.KindFloat64, float64(month), nil
}

func (expr *MonthsExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.End != nil {
		expr.End.Walk(walker)
	}
}

func (expr *MonthsExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	eRes := expr.End.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(sRes.OperatedColumns, eRes.OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type NetWorkDaysExpr struct {
	Start ExprNode
	// cache converted time value if Start is a time string.
	startTime *sqltypes.Time
	End       ExprNode
	// cache converted time value if End is a time string.
	endTime *sqltypes.Time
	List    *ExprList
}

func (expr *NetWorkDaysExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Start.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok := expr.Start.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.startTime = &t
	}
	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.End.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	valueExpr, ok = expr.End.(*ValueExpr)
	if ok {
		_, v, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(v)
		if err != nil {
			return err
		}
		expr.endTime = &t
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			err := e.Check(tblID, kvBase, refs)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (expr *NetWorkDaysExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Start.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.End.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			_, err := e.SQLCheck(binding)
			if err != nil {
				return sqltypes.KindError, err
			}
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *NetWorkDaysExpr) Text() string {
	if expr.List == nil {
		return "NETWORKDAYS(" + expr.Start.Text() + "," + expr.End.Text() + ")"
	}
	return "NETWORKDAYS(" + expr.Start.Text() + "," + expr.End.Text() + "," + expr.List.Text() + ")"
}

func (expr *NetWorkDaysExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *NetWorkDaysExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t1, t2 sqltypes.Time
	if expr.startTime == nil {
		_, v1, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t1, err = convertTime(v1)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t1 = *expr.startTime
	}
	if expr.endTime == nil {
		_, v2, err := expr.End.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t2, err = convertTime(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t2 = *expr.endTime
	}

	days, err := parseWorkdays(t1, t2, row, expr.List, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return sqltypes.KindFloat64, float64(days), nil
}

func parseWorkdays(t1, t2 sqltypes.Time, row sqltypes.SQLRow, list *ExprList, formulas map[string]*FormulaNode) (int, error) {
	// holidays := make(map[string]sqltypes.Time)
	var holidays []sqltypes.Time
	if list != nil {
		for _, e := range list.List {
			_, v, err := e.Eval(row, formulas)
			if err != nil {
				return 0, err
			}

			t, err := convertTime(v)
			if err != nil {
				return 0, err
			}

			holidays = append(holidays, t)
		}
	}

	y1, m1, d1 := t1.Date()
	y2, m2, d2 := t2.Date()
	t1 = sqltypes.Time{Time: time.Date(y1, m1, d1, 0, 0, 0, 0, t1.Location())}
	t2 = sqltypes.Time{Time: time.Date(y2, m2, d2, 0, 0, 0, 0, t2.Location())}

	var workDays int
	isPositive := true

	if t1.Unix() > t2.Unix() {
		isPositive = false
		t := t1
		t1 = t2
		t2 = t
	}

	if t1.Unix() < t2.Unix() {
		day := int(t2.Sub(t1).Hours()/24) + 1
		workDays = day / 7 * 5
		w1 := t1.Weekday()
		w2 := t2.Weekday()
		if day%7 != 0 {
			workDays += computeWorkdays(w1, w2)
		}

		for _, holiday := range holidays {
			if holiday.Weekday() == time.Sunday || holiday.Weekday() == time.Saturday {
				continue
			}
			if holiday.Unix() >= t1.Unix() && holiday.Unix() <= t2.Unix() {
				workDays--
			}
		}
		if isPositive {
			return workDays, nil
		}

		return -workDays, nil
	}

	return 1, nil
}

func computeWorkdays(w1, w2 time.Weekday) int {
	if w1 == w2 {
		if w1 != time.Sunday && w1 != time.Saturday {
			return 1
		}
		return 0
	}
	if w1 != time.Sunday && w1 != time.Saturday {
		if w2 != time.Sunday && w2 != time.Saturday {
			if w2 > w1 {
				return int(w2-w1) + 1
			}
			return 5 + int(w2-w1) + 1
		} else {
			return 5 - int(w1) + 1
		}
	} else if w1 == time.Sunday {
		if w2 != time.Saturday {
			return int(w2)
		} else {
			return 5
		}
	} else if w1 == time.Saturday {
		if w2 != time.Sunday {
			return int(w2)
		} else {
			return 0
		}
	}

	return 0
}

func (expr *NetWorkDaysExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
	if expr.End != nil {
		expr.End.Walk(walker)
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *NetWorkDaysExpr) CalcResultInfo() ResultInfo {
	sRes := expr.Start.CalcResultInfo()
	eRes := expr.End.CalcResultInfo()
	var keys = make([]string, 0, len(sRes.OperatedColumns)+len(eRes.OperatedColumns))
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type NowExpr struct {
}

func (expr *NowExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	return nil
}

func (expr *NowExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	return sqltypes.KindTime, nil
}

func (expr *NowExpr) Text() string {
	return "NOW()"
}

func (expr *NowExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToTimestamp(Tr("NOW")).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindTime, nil
}

func (expr *NowExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	now := time.Now()
	return sqltypes.KindTime, sqltypes.NewDateTime(now), nil
}

func (expr *NowExpr) Walk(walker Walker) {
	walker(expr)
}

func (expr *NowExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType: ResultTypeDate,
		InheritedColumnData: map[string]any{
			"format": "YYYY-MM-DD HH:mm",
		},
	}
}

type SecondExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *SecondExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *SecondExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindDuration, nil
}

func (expr *SecondExpr) Text() string {
	return "SECOND(" + expr.V.Text() + ")"
}

func (expr *SecondExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("SECOND", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SecondExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}
	second := t.Second()

	return sqltypes.KindDuration, float64(second), nil
}

func (expr *SecondExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *SecondExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type TodayExpr struct {
}

func (expr *TodayExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	return nil
}

func (expr *TodayExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	return sqltypes.KindTime, nil
}

func (expr *TodayExpr) Text() string {
	return "TODAY()"
}

func (expr *TodayExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToTimestamp(Tr("TODAY")).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindTime, nil
}

func (expr *TodayExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	now := time.Now()
	y, m, d := now.Date()
	today := sqltypes.NewDate(time.Date(y, m, d, 0, 0, 0, 0, now.Location()))
	return sqltypes.KindTime, today, nil
}

func (expr *TodayExpr) Walk(walker Walker) {
	walker(expr)
}

func (expr *TodayExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType: ResultTypeDate,
		InheritedColumnData: map[string]any{
			"format": "YYYY-MM-DD",
		},
	}
}

type WeekDayExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v     *sqltypes.Time
	Start ExprNode
}

func (expr *WeekDayExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	if expr.Start != nil {
		err := expr.Start.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *WeekDayExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Start != nil {
		_, err := expr.Start.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *WeekDayExpr) Text() string {
	if expr.Start == nil {
		return "WEEKDAY(" + expr.V.Text() + ")"
	}
	return "WEEKDAY(" + expr.V.Text() + ", " + expr.Start.Text() + ")"
}

func (expr *WeekDayExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	start := "sunday"
	if expr.Start != nil {
		e, ok := expr.Start.(*ValueExpr)
		if !ok {
			return sqltypes.KindError, ErrNotSupported
		}
		s, _ := e.V.(string)
		start = strings.ToLower(s)
	}

	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString("(WEEKDAY(")
		kind, err := CastToTimestamp(expr.V).Translate(i, b)
		if err != nil {
			return kind, err
		}
		switch start {
		case "sunday":
			b.WriteString(") + 1)")
		case "monday":
			b.WriteString(") + 6) % 7 + 1")
		default:
			return sqltypes.KindError, ErrNotSupported
		}
		return sqltypes.KindFloat64, nil
	}))

	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *WeekDayExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	weekStart := "sunday"
	if expr.Start != nil {
		_, v2, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		str, err := convertStringNotNull(v2)
		if err != nil {
			str = "sunday"
		}
		weekStart = strings.ToLower(str)
	}

	weekDay := t.Weekday()
	switch weekStart {
	case "saturday":
		adjusted := (int(weekDay) - int(time.Saturday) + 7) % 7
		return sqltypes.KindFloat64, float64(adjusted) + 1, nil
	case "sunday":
		return sqltypes.KindFloat64, float64(weekDay) + 1, nil
	case "monday":
		if float64(weekDay) == 0 {
			return sqltypes.KindFloat64, 7.0, nil
		}
		return sqltypes.KindFloat64, float64(weekDay), nil
	}

	return sqltypes.KindFloat64, float64(weekDay) + 1, nil
}

func (expr *WeekDayExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
}

func (expr *WeekDayExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Start.CalcResultInfo().OperatedColumns...),
	}
}

type WeekNumExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v     *sqltypes.Time
	Start ExprNode
}

func (expr *WeekNumExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	if expr.Start != nil {
		err := expr.Start.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *WeekNumExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Start != nil {
		_, err := expr.Start.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *WeekNumExpr) Text() string {
	if expr.Start == nil {
		return "WEEKNUM(" + expr.V.Text() + ")"
	}
	return "WEEKNUM(" + expr.V.Text() + ", " + expr.Start.Text() + ")"
}

func (expr *WeekNumExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Start != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	kind, err := CastToDouble(Tr("WEEK", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *WeekNumExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	returnType := 1
	if expr.Start != nil {
		_, v2, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		n, err := convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		returnType = int(n)
	}

	if returnType == 21 {
		_, week := t.ISOWeek()
		return sqltypes.KindFloat64, float64(week), nil
	}

	weekStarts := map[int]int{
		1:  0,
		2:  1,
		11: 1,
		12: 2,
		13: 3,
		14: 4,
		15: 5,
		16: 6,
		17: 0,
	}

	weekStart, ok := weekStarts[returnType]
	if !ok {
		return sqltypes.KindError, nil, ErrNum
	}

	week := getWeekNum(t, weekStart)

	return sqltypes.KindFloat64, week, nil
}

func getWeekNum(t sqltypes.Time, weekStart int) float64 {
	y, m, d := t.Date()
	if m == 1 && d == 1 {
		return 1.0
	}
	jan := sqltypes.Time{Time: time.Date(y, 1, 1, 0, 0, 0, 0, t.Location())}
	janDay := jan.Weekday()
	var inc int
	if int(janDay) < weekStart {
		inc = 1
	}

	interval := float64(int(janDay) - weekStart)
	interval = math.Abs(interval)
	t = t.AddDate(0, 0, int(interval))

	hours := t.Sub(jan).Hours() / 24

	week := int(hours)/7 + 1 + inc

	return float64(week)
}

func (expr *WeekNumExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
}

func (expr *WeekNumExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Start.CalcResultInfo().OperatedColumns...),
	}
}

type YearExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *YearExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *YearExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *YearExpr) Text() string {
	return "YEAR(" + expr.V.Text() + ")"
}

func (expr *YearExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("YEAR", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *YearExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	year := t.Year()
	return sqltypes.KindFloat64, float64(year), nil
}

func (expr *YearExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *YearExpr) ImplicitSortKey() (string, bool) {
	cname, ok := expr.V.(*SQLColumnExpr)
	if ok && cname.kind == sqltypes.KindTime {
		return cname.Key, true
	}
	return "", false
}

func (expr *YearExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type StartOfWeekExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v     *sqltypes.Time
	Start ExprNode
}

func (expr *StartOfWeekExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	if expr.Start != nil {
		err := expr.Start.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *StartOfWeekExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Start != nil {
		_, err := expr.Start.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindTime, nil
}

func (expr *StartOfWeekExpr) Text() string {
	if expr.Start == nil {
		return "STARTOFWEEK(" + expr.V.Text() + ")"
	}
	return "STARTOFWEEK(" + expr.V.Text() + ", " + expr.Start.Text() + ")"
}

func (expr *StartOfWeekExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	start := "sunday"
	if expr.Start != nil {
		e, ok := expr.Start.(*ValueExpr)
		if !ok {
			return sqltypes.KindError, ErrNotSupported
		}
		s, _ := e.V.(string)
		start = strings.ToLower(s)
	}

	buf.WriteString("(")
	kind, err := CastToTimestamp(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" - INTERVAL 1 DAY * ((WEEKDAY(")
	kind, err = CastToTimestamp(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	switch start {
	case "sunday":
		buf.WriteString(")))")
	case "monday":
		buf.WriteString(") + 6) % 7)")
	default:
		return sqltypes.KindError, ErrNotSupported
	}
	buf.WriteString(")")
	return sqltypes.KindTime, nil
}

func (expr *StartOfWeekExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	weekStart := 0
	if expr.Start != nil {
		_, v2, err := expr.Start.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		n, err := convertString(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if strings.ToLower(n) == "monday" {
			weekStart = 1
		} else if strings.ToLower(n) == "saturday" {
			weekStart = 6
		}
	}

	startDate := getStartOfWeek(t, weekStart)

	return sqltypes.KindTime, startDate, nil
}

func getStartOfWeek(t sqltypes.Time, weekStart int) sqltypes.Time {
	interval := (int(t.Weekday()) - weekStart + 7) % 7

	startDate := sqltypes.NewDate(time.Date(t.Year(), t.Month(), t.Day()-interval, 0, 0, 0, 0, time.Local))

	return startDate
}

func (expr *StartOfWeekExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Start != nil {
		expr.Start.Walk(walker)
	}
}

func (expr *StartOfWeekExpr) ImplicitSortKey() (string, bool) {
	cname, ok := expr.V.(*SQLColumnExpr)
	if ok && cname.kind == sqltypes.KindTime {
		return cname.Key, true
	}
	return "", false
}

func (expr *StartOfWeekExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeDate,
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Start.CalcResultInfo().OperatedColumns...),
	}
}

type QuarterExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *QuarterExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *QuarterExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *QuarterExpr) Text() string {
	return "QUARTER(" + expr.V.Text() + ")"
}

func (expr *QuarterExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("QUARTER", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *QuarterExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	quarter := getQuarter(t.Month())

	return sqltypes.KindFloat64, quarter, nil
}

func getQuarter(month time.Month) float64 {
	if month >= time.January && month <= time.March {
		return 1.0
	}
	if month >= time.April && month <= time.June {
		return 2.0
	}
	if month >= time.July && month <= time.September {
		return 3.0
	}

	return 4.0
}

func (expr *QuarterExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *QuarterExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type ISODateExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *ISODateExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *ISODateExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *ISODateExpr) Text() string {
	return "ISODATE(" + expr.V.Text() + ")"
}

func (expr *ISODateExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("STRFTIME(")
	kind, err := CastToTimestamp(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", '%Y-%m-%d')")
	return sqltypes.KindString, nil
}

func (expr *ISODateExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	layout := "2006-01-02"
	isoDate := t.Format(layout)

	return sqltypes.KindString, isoDate, nil
}

func (expr *ISODateExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ISODateExpr) ImplicitSortKey() (string, bool) {
	cname, ok := expr.V.(*SQLColumnExpr)
	if ok && cname.kind == sqltypes.KindTime {
		return cname.Key, true
	}
	return "", false
}

func (expr *ISODateExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type ISOWeekNumExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *ISOWeekNumExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *ISOWeekNumExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *ISOWeekNumExpr) Text() string {
	return "ISOWEEKNUM(" + expr.V.Text() + ")"
}

func (expr *ISOWeekNumExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(Tr("WEEK", CastToTimestamp(expr.V))).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *ISOWeekNumExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	_, week := t.ISOWeek()

	return sqltypes.KindFloat64, float64(week), nil
}

func (expr *ISOWeekNumExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ISOWeekNumExpr) ImplicitSortKey() (string, bool) {
	cname, ok := expr.V.(*SQLColumnExpr)
	if ok && cname.kind == sqltypes.KindTime {
		return cname.Key, true
	}
	return "", false
}

func (expr *ISOWeekNumExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type ISOMonthExpr struct {
	V ExprNode
	// cache converted time value if V is a time string.
	v *sqltypes.Time
}

func (expr *ISOMonthExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if valueExpr, ok := expr.V.(*ValueExpr); ok {
		_, value, err := valueExpr.Eval(nil, nil)
		if err != nil {
			return err
		}
		t, err := convertTime(value)
		if err != nil {
			return err
		}
		expr.v = &t
	}
	return nil
}

func (expr *ISOMonthExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *ISOMonthExpr) Text() string {
	return "ISOMONTH(" + expr.V.Text() + ")"
}

func (expr *ISOMonthExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("STRFTIME(")
	kind, err := CastToTimestamp(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", '%Y-%m')")
	return sqltypes.KindString, nil
}

func (expr *ISOMonthExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var t sqltypes.Time
	if expr.v == nil {
		_, v, err := expr.V.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		t, err = convertTime(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
	} else {
		t = *expr.v
	}

	layout := "2006-01"
	isoMonth := t.Format(layout)

	return sqltypes.KindString, isoMonth, nil
}

func (expr *ISOMonthExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ISOMonthExpr) ImplicitSortKey() (string, bool) {
	cname, ok := expr.V.(*SQLColumnExpr)
	if ok && cname.kind == sqltypes.KindTime {
		return cname.Key, true
	}
	return "", false
}

func (expr *ISOMonthExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeNumber,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}
