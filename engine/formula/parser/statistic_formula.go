package parser

import (
	"bytes"
	"fmt"
	"math"
	"sort"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

type AverageExpr struct {
	List *ExprList
}

func (expr *AverageExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *AverageExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *AverageExpr) Text() string {
	return "AVERAGE(" + expr.List.Text() + ")"
}

func (expr *AverageExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *AverageExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var sum float64
	var num float64
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, ErrNaN
		}
		n, err := convertNumber(v)
		if err != nil {
			return sqltypes.KindError, nil, ErrNaN
		}
		sum = sum + n
		num++
	}

	if num == 0 {
		return sqltypes.KindFloat64, 0.0, nil
	}

	avg := sum / num

	return sqltypes.KindFloat64, avg, nil
}

func (expr *AverageExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *AverageExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type CountExpr struct {
	List *ExprList
}

func (expr *CountExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *CountExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CountExpr) Text() string {
	return "COUNT(" + expr.List.Text() + ")"
}

func (expr *CountExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var count float64
	for _, e := range expr.List.List {
		k, v, err := e.Eval(row, formulas)
		if err != nil {
			continue
		}
		if (k != sqltypes.KindFloat64 && k != sqltypes.KindDuration) || v == nil {
			continue
		}
		count++
	}

	return sqltypes.KindFloat64, count, nil
}

func (expr *CountExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *CountExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type CountaExpr struct {
	List *ExprList
}

func (expr *CountaExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *CountaExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CountaExpr) Text() string {
	return "COUNTA(" + expr.List.Text() + ")"
}

func (expr *CountaExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountaExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var count float64
	for _, e := range expr.List.List {
		k, v, err := e.Eval(row, formulas)
		if err != nil {
			count++
			continue
		}
		if k == sqltypes.KindSlice {
			slice, ok := v.(*sqltypes.SQLSlice)
			if !ok || len(slice.Elements) == 0 {
				continue
			}
		} else if v == nil || v == "" {
			continue
		}
		count++
	}

	return sqltypes.KindFloat64, count, nil
}

func (expr *CountaExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *CountaExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type CountAllExpr struct {
	List *ExprList
}

func (expr *CountAllExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *CountAllExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CountAllExpr) Text() string {
	return "COUNTALL(" + expr.List.Text() + ")"
}

func (expr *CountAllExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountAllExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var count float64
	for range expr.List.List {
		count++
	}

	return sqltypes.KindFloat64, count, nil
}

func (expr *CountAllExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *CountAllExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type CountBlankExpr struct {
	List *ExprList
}

func (expr *CountBlankExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *CountBlankExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CountBlankExpr) Text() string {
	return "COUNTBLANK(" + expr.List.Text() + ")"
}

func (expr *CountBlankExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountBlankExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var count float64
	for _, e := range expr.List.List {
		k, v, err := e.Eval(row, formulas)
		if err != nil {
			continue
		}
		if k == sqltypes.KindSlice {
			slice, ok := v.(*sqltypes.SQLSlice)
			if !ok || len(slice.Elements) == 0 {
				count++
				continue
			}
		} else if v == nil || v == "" {
			count++
			continue
		}
	}

	return sqltypes.KindFloat64, count, nil
}

func (expr *CountBlankExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *CountBlankExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type CountItemsExpr struct {
	V         ExprNode
	valid     bool
	columnKey string
	// The joinIndex represents the index of the table containing the current column, specifically intended for use in Join operations.
	joinIndex int
}

func (expr *CountItemsExpr) Text() string {
	return "COUNTITEMS(" + expr.V.Text() + ")"
}

func (expr *CountItemsExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountItemsExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *CountItemsExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	table, err := kvBase.GetTableByID(tblID, false, nil)
	if err != nil {
		return fmt.Errorf("no such table %s in base %s: %w", tblID, kvBase.ID, err)
	}
	valExpr, ok := expr.V.(*ValueExpr)
	if !ok {
		return fmt.Errorf("invalid argument expression in %v", expr.Text())
	}
	colName, ok := valExpr.V.(string)
	if valExpr.K != sqltypes.KindString || !ok {
		return fmt.Errorf("invalid argument value in %v", expr.Text())
	}
	column, ok := table.ColumnsByName[colName]
	if !ok {
		return fmt.Errorf("no such column %s in table %s from base %s", colName, tblID, kvBase.ID)
	}
	switch column.Type {
	case "multiple-select", "file", "image", "collaborator":
		expr.valid = true
		expr.columnKey = column.Key
	default:
		return fmt.Errorf("unsupported column type in %s", expr.Text())
	}
	return nil
}

func (expr *CountItemsExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	k, err := expr.V.SQLCheck(binding)
	if err != nil {
		return k, err
	}
	colExpr, ok := expr.V.(*SQLColumnExpr)
	if !ok {
		return sqltypes.KindError, fmt.Errorf("invalid argument expression in %v", expr.Text())
	}
	switch colExpr.Type {
	case "multiple-select", "file", "image", "collaborator":
		expr.valid = true
		expr.joinIndex = colExpr.JoinIndex
		expr.columnKey = colExpr.Key
	default:
		return sqltypes.KindError, fmt.Errorf("unsupported column type in %s", expr.Text())
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CountItemsExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	if !expr.valid {
		return sqltypes.KindError, nil, fmt.Errorf("invalid column")
	}
	var value interface{}
	if jointRow, ok := row.(*sqltypes.JointRow); ok {
		value = jointRow.Gets(expr.joinIndex, expr.columnKey)
	} else {
		value = row.Get(expr.columnKey)
	}
	v, ok := value.(*sqltypes.SQLSlice)
	if !ok {
		return sqltypes.KindFloat64, float64(0), nil
	}
	return sqltypes.KindFloat64, float64(len(v.Elements)), nil
}

func (expr *CountItemsExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.columnKey),
		ResultType:      ResultTypeNumber,
	}
}

type MaxExpr struct {
	List *ExprList
}

func (expr *MaxExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *MaxExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MaxExpr) Text() string {
	return "MAX(" + expr.List.Text() + ")"
}

func (expr *MaxExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *MaxExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	inf := math.Inf(-1)
	max := inf
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if n > max {
			max = n
		}
	}

	if max == inf {
		return sqltypes.KindFloat64, nil, nil
	}

	return sqltypes.KindFloat64, max, nil
}

func (expr *MaxExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *MaxExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type MinExpr struct {
	List *ExprList
}

func (expr *MinExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *MinExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MinExpr) Text() string {
	return "MIN(" + expr.List.Text() + ")"
}

func (expr *MinExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *MinExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	inf := math.Inf(1)
	min := inf
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if n < min {
			min = n
		}
	}

	if min == inf {
		return sqltypes.KindFloat64, nil, nil
	}

	return sqltypes.KindFloat64, min, nil
}

func (expr *MinExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *MinExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type LargeExpr struct {
	List *ExprList
}

func (expr *LargeExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	if len(expr.List.List) < 2 {
		return fmt.Errorf("LARGE() requires at least two parameters")
	}
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *LargeExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if len(expr.List.List) < 2 {
		return sqltypes.KindError, fmt.Errorf("LARGE() requires at least two parameters")
	}

	var kind sqltypes.Kind
	for i, e := range expr.List.List {
		k, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		if i == 0 {
			kind = k
		}
	}

	return kind, nil
}

func (expr *LargeExpr) Text() string {
	return "LARGE(" + expr.List.Text() + ")"
}

func (expr *LargeExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *LargeExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	return evalLargeSmallExpr(expr.List, row, formulas, true)
}

func (expr *LargeExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *LargeExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type SmallExpr struct {
	List *ExprList
}

func (expr *SmallExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	if len(expr.List.List) < 2 {
		return fmt.Errorf("SMALL() requires at least two parameters")
	}
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *SmallExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if len(expr.List.List) < 2 {
		return sqltypes.KindError, fmt.Errorf("SMALL() requires at least two parameters")
	}

	var kind sqltypes.Kind
	for i, e := range expr.List.List {
		k, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		if i == 0 {
			kind = k
		}
	}

	return kind, nil
}

func (expr *SmallExpr) Text() string {
	return "SMALL(" + expr.List.Text() + ")"
}

func (expr *SmallExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *SmallExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	return evalLargeSmallExpr(expr.List, row, formulas, false)
}

func (expr *SmallExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *SmallExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

func evalLargeSmallExpr(list *ExprList, row sqltypes.SQLRow, formulas map[string]*FormulaNode, desc bool) (sqltypes.Kind, interface{}, error) {
	var kind sqltypes.Kind
	var items []interface{}
	for i, e := range list.List {
		k, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		// The last parameter must be a number.
		if i == len(list.List)-1 {
			if k != sqltypes.KindFloat64 && k != sqltypes.KindDuration {
				return sqltypes.KindError, nil, ErrValue
			}
			items = append(items, v)
			continue
		}

		// A KindSlice value should use the first element.
		if k == sqltypes.KindSlice {
			s, ok := v.(*sqltypes.SQLSlice)
			if !ok {
				continue
			}
			k, v = s.FirstDisplayValue()
		}

		// A KindString value should be parsed as a time string.
		if k == sqltypes.KindString {
			k = sqltypes.KindTime
			s, _ := v.(string)
			v, err = utils.ParseTime(s)
			if err != nil {
				v = nil
			}
		}

		if k != sqltypes.KindFloat64 && k != sqltypes.KindDuration && k != sqltypes.KindTime {
			return sqltypes.KindError, nil, ErrValue
		}

		// All parameter except the last should have the same type
		if i == 0 {
			kind = k
		} else if k != kind {
			return sqltypes.KindError, nil, ErrValue
		}
		if v == nil {
			if kind == sqltypes.KindFloat64 || kind == sqltypes.KindDuration {
				items = append(items, 0.0)
			} else if kind == sqltypes.KindTime {
				return sqltypes.KindError, nil, ErrValue
			}
		} else {
			items = append(items, v)
		}
	}

	num, ok := items[len(items)-1].(float64)
	if !ok {
		return sqltypes.KindError, nil, ErrValue
	}
	items = items[:len(items)-1]

	if desc {
		sort.Slice(items, func(i, j int) bool {
			return sqltypes.Compare(items[i], items[j]) > 0
		})
	} else {
		sort.Slice(items, func(i, j int) bool {
			return sqltypes.Compare(items[i], items[j]) < 0
		})
	}

	index := int(num - 1)
	if float64(index) != num-1 || index < 0 || index >= len(items) {
		return sqltypes.KindError, nil, ErrValue
	}

	return kind, items[index], nil
}
