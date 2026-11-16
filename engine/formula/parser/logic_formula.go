package parser

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

type AndExpr struct {
	List *ExprList
}

func (expr *AndExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *AndExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindBool, nil
}

func (expr *AndExpr) Text() string {
	return "AND(" + expr.List.Text() + ")"
}

func (expr *AndExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	for i, item := range expr.List.List {
		if i > 0 {
			buf.WriteString(" AND ")
		}

		t := Translator(item)
		if info.Language == "formula" {
			t = CastToBoolean(item)
		}
		kind, err := t.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *AndExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		b, err := convertBool(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if !b {
			return sqltypes.KindBool, false, nil
		}
	}

	return sqltypes.KindBool, true, nil
}

func (expr *AndExpr) Walk(walker Walker) {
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

func (expr *AndExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeBool,
	}
}

type IfExpr struct {
	Logic       ExprNode
	V1          ExprNode
	V2          ExprNode
	Kind        sqltypes.Kind
	resultIndex int // Selected result argument from the latest Eval; zero means no result argument.
}

func (expr *IfExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Logic.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.V2 != nil {
		err = expr.V2.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *IfExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Logic.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	kind, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.V2 != nil {
		_, err = expr.V2.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	expr.Kind = kind
	return kind, nil
}

func (expr *IfExpr) Text() string {
	return "IF(" + expr.Logic.Text() + "," + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *IfExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	var castFunc func(Translator) *CastExpr
	switch expr.Kind {
	case sqltypes.KindFloat64:
		castFunc = CastToDouble
	case sqltypes.KindDuration:
		castFunc = CastToInteger
	case sqltypes.KindBool:
		castFunc = CastToBoolean
	case sqltypes.KindString:
		castFunc = CastToVarchar
	case sqltypes.KindTime:
		castFunc = CastToTimestamp
	default:
		return sqltypes.KindError, ErrNotSupported
	}

	buf.WriteString("(IF (")
	logic := Translator(expr.Logic)
	if info.Language == "formula" {
		logic = CastToBoolean(expr.Logic)
	}
	kind, err := logic.Translate(info, buf)
	if err != nil {
		return kind, err
	}

	buf.WriteString(", ")
	v1 := Translator(expr.V1)
	if info.Language == "formula" {
		v1 = castFunc(expr.V1)
	}
	kind, err = v1.Translate(info, buf)
	if err != nil {
		return kind, err
	}

	buf.WriteString(", ")
	v2 := Translator(expr.V2)
	if info.Language == "formula" {
		v2 = castFunc(expr.V2)
	}
	kind, err = v2.Translate(info, buf)
	if err != nil {
		return kind, err
	}

	buf.WriteString(") )")

	return expr.Kind, nil
}

func (expr *IfExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	expr.resultIndex = 0
	_, v1, _ := expr.Logic.Eval(row, formulas)
	logic, _ := convertBool(v1)

	if logic {
		k2, v2, err := expr.V1.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		expr.resultIndex = 1
		return k2, v2, nil
	}

	if expr.V2 == nil {
		return sqltypes.KindString, "", nil
	}
	k3, v3, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	expr.resultIndex = 2
	return k3, v3, nil
}

func (expr *IfExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Logic != nil {
		expr.Logic.Walk(walker)
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *IfExpr) CalcResultInfo() ResultInfo {
	lgRes := expr.Logic.CalcResultInfo()
	v1Res := expr.V1.CalcResultInfo()

	return ResultInfo{
		OperatedColumns: append(lgRes.OperatedColumns, collectOperatedColumns(expr.V1, expr.V2)...),
		ResultType:      v1Res.ResultType,
	}
}

type IfsExpr struct {
	List        *ExprList
	Kind        sqltypes.Kind
	resultIndex int // Selected result index in List from the latest Eval; zero means no result.
}

func (expr *IfsExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *IfsExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind := sqltypes.KindOther
	for i, e := range expr.List.List {
		k, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		if i == 1 {
			kind = k
		}
	}
	expr.Kind = kind
	return kind, nil
}

func (expr *IfsExpr) Text() string {
	return "IFS(" + expr.List.Text() + ")"
}

func (expr *IfsExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	var castFunc func(Translator) *CastExpr
	switch expr.Kind {
	case sqltypes.KindFloat64:
		castFunc = CastToDouble
	case sqltypes.KindDuration:
		castFunc = CastToInteger
	case sqltypes.KindBool:
		castFunc = CastToBoolean
	case sqltypes.KindString:
		castFunc = CastToVarchar
	case sqltypes.KindTime:
		castFunc = CastToTimestamp
	default:
		return sqltypes.KindError, ErrNotSupported
	}

	buf.WriteString("(CASE ")
	isLogic := true
	for _, e := range expr.List.List {
		if isLogic {
			logic := Translator(e)
			if info.Language == "formula" {
				logic = CastToBoolean(e)
			}
			buf.WriteString(" WHEN ")
			kind, err := logic.Translate(info, buf)
			if err != nil {
				return kind, err
			}
			isLogic = false
		} else {
			v := Translator(e)
			if info.Language == "formula" {
				v = castFunc(e)
			}
			buf.WriteString(" THEN ")
			kind, err := v.Translate(info, buf)
			if err != nil {
				return kind, err
			}
			isLogic = true
		}
	}
	buf.WriteString(" END)")

	return expr.Kind, nil
}

func (expr *IfsExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	expr.resultIndex = 0
	var logic bool
	isLogic := true
	// ifs(1>2, 1, 2>3, 2, 3>2, 3)
	for i, e := range expr.List.List {
		if isLogic {
			_, v, _ := e.Eval(row, formulas)
			b, _ := convertBool(v)
			isLogic = false
			logic = b
			continue
		}
		if logic {
			k, v, err := e.Eval(row, formulas)
			if err != nil {
				return sqltypes.KindError, nil, err
			}
			expr.resultIndex = i
			return k, v, nil
		}
		isLogic = true
	}

	return sqltypes.KindError, nil, ErrNotApplicable
}

func (expr *IfsExpr) Walk(walker Walker) {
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

func (expr *IfsExpr) CalcResultInfo() ResultInfo {
	var resultInfo ResultInfo
	for i, l := range expr.List.List {
		info := l.CalcResultInfo()
		if i == 1 {
			resultInfo.ResultType = info.ResultType
		}
		resultInfo.OperatedColumns = append(resultInfo.OperatedColumns, info.OperatedColumns...)
	}
	return resultInfo
}

type NotExpr struct {
	V ExprNode
}

func (expr *NotExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *NotExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *NotExpr) Text() string {
	return "NOT(" + expr.V.Text() + ")"
}

func (expr *NotExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToBoolean(expr.V)
	}
	buf.WriteString("(NOT ")
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *NotExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	b, err := convertBool(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if b {
		return sqltypes.KindBool, false, nil
	}

	return sqltypes.KindBool, true, nil
}

func (expr *NotExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *NotExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeBool,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type OrExpr struct {
	List *ExprList
}

func (expr *OrExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *OrExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindBool, nil
}

func (expr *OrExpr) Text() string {
	return "OR(" + expr.List.Text() + ")"
}

func (expr *OrExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	for i, item := range expr.List.List {
		if i > 0 {
			buf.WriteString(" OR ")
		}

		t := Translator(item)
		if info.Language == "formula" {
			t = CastToBoolean(item)
		}
		kind, err := t.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *OrExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		b, err := convertBool(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if b {
			return sqltypes.KindBool, true, nil
		}
	}

	return sqltypes.KindBool, false, nil
}

func (expr *OrExpr) Walk(walker Walker) {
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

func (expr *OrExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeBool,
	}
}

type XorExpr struct {
	List *ExprList
}

func (expr *XorExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *XorExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindBool, nil
}

func (expr *XorExpr) Text() string {
	return "XOR(" + expr.List.Text() + ")"
}

func (expr *XorExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *XorExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var count int
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		b, err := convertBool(v)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if b {
			count++
		}
	}

	if count%2 == 0 {
		return sqltypes.KindBool, false, nil
	}

	return sqltypes.KindBool, true, nil
}

func (expr *XorExpr) Walk(walker Walker) {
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

func (expr *XorExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeBool,
	}
}

type SwitchExpr struct {
	Logic       ExprNode
	List        *ExprList
	Default     ExprNode
	resultIndex int // Selected result index in List from the latest Eval; -1 means no result.
}

func (expr *SwitchExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Logic.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	c := len(expr.List.List)
	// without default value
	if c%2 == 0 {
		return nil
	}
	expr.Default = expr.List.List[c-1]
	err = expr.Default.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *SwitchExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Logic.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	c := len(expr.List.List)
	// without default value
	if c%2 == 0 {
		return sqltypes.KindOther, nil
	}

	expr.Default = expr.List.List[c-1]
	_, err = expr.Default.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindOther, nil
}

func (expr *SwitchExpr) Text() string {
	return "SWITCH(" + expr.Logic.Text() + "," + expr.List.Text() + ")"
}

func (expr *SwitchExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *SwitchExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	expr.resultIndex = -1
	_, logic, _ := expr.Logic.Eval(row, formulas)

	if logic == nil {
		logic = ""
	}

	isMatch := false
	isLogic := true
	for i, e := range expr.List.List {
		if isLogic {
			_, v, _ := e.Eval(row, formulas)
			if v == nil {
				v = ""
			}
			isLogic = false
			if logic == v {
				isMatch = true
			}
			continue
		}

		if isMatch {
			k, v, err := e.Eval(row, formulas)
			if err != nil {
				return sqltypes.KindError, nil, err
			}
			expr.resultIndex = i
			return k, v, nil
		}
		isLogic = true
	}
	if expr.Default == nil {
		return sqltypes.KindString, "", nil
	}
	deKind, de, err := expr.Default.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	expr.resultIndex = len(expr.List.List) - 1
	return deKind, de, nil
}

func (expr *SwitchExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Logic != nil {
		expr.Logic.Walk(walker)
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
	if expr.Default != nil {
		expr.Default.Walk(walker)
	}
}

func (expr *SwitchExpr) CalcResultInfo() ResultInfo {
	// Check appends the trailing List element to Default, so iterating List
	// already covers it. List holds [case, value] pairs, which puts the first
	// result branch at index 1, or at index 0 when the default is the only
	// element.
	resultIndex := 1
	if len(expr.List.List) == 1 {
		resultIndex = 0
	}
	var resultType ResultType
	keys := make([]string, 0)
	for i, l := range expr.List.List {
		info := l.CalcResultInfo()
		if i == resultIndex {
			resultType = info.ResultType
		}
		keys = append(keys, info.OperatedColumns...)
	}
	keys = append(keys, expr.Logic.CalcResultInfo().OperatedColumns...)

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      resultType,
	}
}

type IsEmptyExpr struct {
	V         ExprNode
	columnKey string
	tableID   string
	kind      sqltypes.Kind
}

func (expr *IsEmptyExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	expr.tableID = tblID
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

	columnNameExpr := &ColumnNameExpr{
		TableID: tblID,
		Name:    column.Name,
		Key:     column.Key,
	}
	key := columnNameExpr.TableID + columnNameExpr.Key
	refs[key] = columnNameExpr

	expr.columnKey = column.Key
	expr.kind = column.ElmtKind
	return nil
}

func (expr *IsEmptyExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if e, ok := expr.V.(*SQLColumnExpr); ok {
		column, err := e.findColumn(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		expr.columnKey = column.Key
		expr.kind = column.ElmtKind
	} else {
		return sqltypes.KindError, fmt.Errorf("invalid argument value in %v", expr.Text())
	}
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}

	return sqltypes.KindBool, nil
}

func (expr *IsEmptyExpr) Text() string {
	return "ISEMPTY(" + expr.V.Text() + ")"
}

func (expr *IsEmptyExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *IsEmptyExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	v, err := getExprValue(expr.tableID, expr.columnKey, row, formulas)
	if err != nil {
		return sqltypes.KindBool, true, nil
	}
	switch val := v.(type) {
	case *sqltypes.SQLSlice:
		if val == nil || len(val.Elements) == 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case nil:
		if expr.kind == sqltypes.KindBool {
			return sqltypes.KindBool, false, nil
		}
		return sqltypes.KindBool, true, nil
	case string:
		if val == "" {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	default:
		return sqltypes.KindBool, false, nil
	}
}

func (expr *IsEmptyExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *IsEmptyExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.columnKey),
		ResultType:      ResultTypeBool,
	}
}

type IsAnyOfExpr struct {
	Expr ExprNode
	List *ExprList

	column  *sqltypes.Column
	tableID string
}

func (expr *IsAnyOfExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	expr.tableID = tblID
	table, err := kvBase.GetTableByID(tblID, false, nil)
	if err != nil {
		return fmt.Errorf("no such table %s in base %s: %w", tblID, kvBase.ID, err)
	}
	valExpr, ok := expr.Expr.(*ValueExpr)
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
	if column.Type != "single-select" && column.Type != "department-single-select" {
		return fmt.Errorf("only single-select or department-single-select column supports isanyof expression")
	}
	expr.column = column

	columnNameExpr := &ColumnNameExpr{
		TableID: tblID,
		Name:    column.Name,
		Key:     column.Key,
	}
	key := columnNameExpr.TableID + columnNameExpr.Key
	refs[key] = columnNameExpr

	err = expr.Expr.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}

	for _, e := range expr.List.List {
		if err = e.Check(tblID, kvBase, refs); err != nil {
			return err
		}
	}

	return nil
}

func (expr *IsAnyOfExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if e, ok := expr.Expr.(*SQLColumnExpr); ok {
		column, err := e.findColumn(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		expr.column = column
	} else {
		return sqltypes.KindError, fmt.Errorf("invalid argument value in %v", expr.Text())
	}

	_, err := expr.Expr.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}

	for _, e := range expr.List.List {
		_, err = e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}

	return sqltypes.KindBool, nil
}

func (expr *IsAnyOfExpr) Text() string {
	var text string

	list := make([]string, 0)
	for _, l := range expr.List.List {
		list = append(list, l.Text())
	}

	text = fmt.Sprintf(`ISANYOF("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))

	return text
}

func (expr *IsAnyOfExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *IsAnyOfExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	v, err := getExprValue(expr.tableID, expr.column.Key, row, formulas)
	if err != nil {
		return sqltypes.KindBool, false, nil
	}

	switch v.(type) {
	case string, float64:
	default:
		return sqltypes.KindBool, false, nil
	}

	list := expr.List.List
	for _, e := range list {
		_, v1, _ := e.Eval(row, formulas)
		if v == v1 {
			return sqltypes.KindBool, true, nil
		}
	}
	return sqltypes.KindBool, false, nil
}

func (expr *IsAnyOfExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *IsAnyOfExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	keys = append(keys, expr.Expr.CalcResultInfo().OperatedColumns...)
	if expr.column != nil {
		keys = append(keys, expr.column.Key)
	}

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeBool,
	}
}

type IsNoneOfExpr struct {
	Expr ExprNode
	List *ExprList

	column  *sqltypes.Column
	tableID string
}

func (expr *IsNoneOfExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	expr.tableID = tblID
	table, err := kvBase.GetTableByID(tblID, false, nil)
	if err != nil {
		return fmt.Errorf("no such table %s in base %s: %w", tblID, kvBase.ID, err)
	}
	valExpr, ok := expr.Expr.(*ValueExpr)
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
	if column.Type != "single-select" && column.Type != "department-single-select" {
		return fmt.Errorf("only single-select or department-single-select column supports isnoneof expression")
	}
	expr.column = column

	columnNameExpr := &ColumnNameExpr{
		TableID: tblID,
		Name:    column.Name,
		Key:     column.Key,
	}
	key := columnNameExpr.TableID + columnNameExpr.Key
	refs[key] = columnNameExpr

	err = expr.Expr.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}

	for _, e := range expr.List.List {
		if err = e.Check(tblID, kvBase, refs); err != nil {
			return err
		}
	}

	return nil
}

func (expr *IsNoneOfExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if e, ok := expr.Expr.(*SQLColumnExpr); ok {
		column, err := e.findColumn(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		expr.column = column
	} else {
		return sqltypes.KindError, fmt.Errorf("invalid argument value in %v", expr.Text())
	}

	_, err := expr.Expr.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}

	for _, e := range expr.List.List {
		_, err = e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}

	return sqltypes.KindBool, nil
}

func (expr *IsNoneOfExpr) Text() string {
	var text string

	list := make([]string, 0)
	for _, l := range expr.List.List {
		list = append(list, l.Text())
	}

	text = fmt.Sprintf(`ISNONEOF("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))

	return text
}

func (expr *IsNoneOfExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *IsNoneOfExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	v, err := getExprValue(expr.tableID, expr.column.Key, row, formulas)
	if err != nil {
		return sqltypes.KindBool, true, nil
	}

	switch v.(type) {
	case string, float64:
	default:
		return sqltypes.KindBool, true, nil
	}

	list := expr.List.List
	for _, e := range list {
		_, v1, _ := e.Eval(row, formulas)

		if v == v1 {
			return sqltypes.KindBool, false, nil
		}
	}
	return sqltypes.KindBool, true, nil
}

func (expr *IsNoneOfExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			if e != nil {
				e.Walk(walker)
			}
		}
	}
}

func (expr *IsNoneOfExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	keys = append(keys, expr.Expr.CalcResultInfo().OperatedColumns...)
	if expr.column != nil {
		keys = append(keys, expr.column.Key)
	}

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeBool,
	}
}

func convertBool(value interface{}) (bool, error) {
	switch v := value.(type) {
	case bool:
		if v {
			return true, nil
		}
		return false, nil
	case string:
		if v != "" {
			return true, nil
		}
		return false, nil
	case float64:
		if v != 0 {
			return true, nil
		}
		return false, nil
	case time.Time:
		if value != nil {
			return true, nil
		}
		return false, nil
	case sqltypes.Time:
		if value != nil {
			return true, nil
		}
		return false, nil
	case *sqltypes.SQLSlice:
		_, displayValue := getDisplayValue(value)
		return convertBool(displayValue)
	case nil:
		return false, nil
	}

	return false, ErrValue
}

type IsErrorExpr struct {
	V ExprNode
}

func (expr *IsErrorExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *IsErrorExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *IsErrorExpr) Text() string {
	return "ISERROR(" + expr.V.Text() + ")"
}

func (expr *IsErrorExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *IsErrorExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	k, _, _ := expr.V.Eval(row, formulas)
	if k == sqltypes.KindError {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *IsErrorExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *IsErrorExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeBool,
	}
}
