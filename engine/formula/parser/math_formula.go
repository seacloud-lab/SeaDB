package parser

import (
	"bytes"
	"math"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/shopspring/decimal"
)

type AbsExpr struct {
	V ExprNode
}

func (expr *AbsExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *AbsExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *AbsExpr) Text() string {
	return "ABS(" + expr.V.Text() + ")"
}

func (expr *AbsExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("ABS", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *AbsExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return sqltypes.KindFloat64, math.Abs(n), nil
}

func (expr *AbsExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *AbsExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type AddExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *AddExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *AddExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *AddExpr) Text() string {
	return "ADD(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *AddExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" + ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *AddExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	f1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	f2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	return sqltypes.KindFloat64, f1 + f2, nil
}

func (expr *AddExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *AddExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type CeilingExpr struct {
	V            ExprNode
	Significance ExprNode
}

func (expr *CeilingExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Significance != nil {
		err = expr.Significance.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *CeilingExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Significance != nil {
		_, err = expr.Significance.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CeilingExpr) Text() string {
	if expr.Significance == nil {
		return "CEILING(" + expr.V.Text() + ")"
	}
	return "CEILING(" + expr.V.Text() + "," + expr.Significance.Text() + ")"
}

func (expr *CeilingExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Significance != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("CEILING", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *CeilingExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	var n2 float64 = 1
	if expr.Significance != nil {
		_, sign, err := expr.Significance.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n2, err = convertNumber(sign)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if n2 == 0 {
			return sqltypes.KindFloat64, 0.0, nil
		}
	}

	if n1 > 0 && n2 < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	// ceil(111.1, 1.1) will return 111.10000000000001
	f := math.Ceil(n1/n2) * n2

	return sqltypes.KindFloat64, f, nil
}

func (expr *CeilingExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Significance != nil {
		expr.Significance.Walk(walker)
	}
}

func (expr *CeilingExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Significance.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type DivideExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *DivideExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *DivideExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *DivideExpr) Text() string {
	return "DIVIDE(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *DivideExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" / ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *DivideExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n2 == 0 {
		return sqltypes.KindError, nil, ErrDivZero
	}

	f := n1 / n2

	return sqltypes.KindFloat64, f, nil
}

func (expr *DivideExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *DivideExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type EqualExpr struct {
	V1       ExprNode
	V2       ExprNode
	binaryOp *BinaryOpExpr
}

func (expr *EqualExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	expr.binaryOp = &BinaryOpExpr{Op: EQ, L: expr.V1, R: expr.V2}
	return nil
}

func (expr *EqualExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	expr.binaryOp = &BinaryOpExpr{Op: EQ, L: expr.V1, R: expr.V2}
	return sqltypes.KindBool, nil
}

func (expr *EqualExpr) Text() string {
	return "EQUAL(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *EqualExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" = ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *EqualExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	return expr.binaryOp.Eval(row, formulas)
}

func (expr *EqualExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *EqualExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type EvenExpr struct {
	V ExprNode
}

func (expr *EvenExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *EvenExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *EvenExpr) Text() string {
	return "EVEN(" + expr.V.Text() + ")"
}

func (expr *EvenExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("EVEN", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *EvenExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	ceilNum := math.Ceil(n)
	if int64(ceilNum)%2 == 0 {
		return sqltypes.KindFloat64, ceilNum, nil
	}

	return sqltypes.KindFloat64, ceilNum + 1, nil
}

func (expr *EvenExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *EvenExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type ExpExpr struct {
	V ExprNode
}

func (expr *ExpExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ExpExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *ExpExpr) Text() string {
	return "EXP(" + expr.V.Text() + ")"
}

func (expr *ExpExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *ExpExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	f := math.Exp(n)
	return sqltypes.KindFloat64, f, nil
}

func (expr *ExpExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ExpExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type FloorExpr struct {
	V            ExprNode
	Significance ExprNode
}

func (expr *FloorExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Significance != nil {
		err := expr.Significance.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *FloorExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Significance != nil {
		_, err := expr.Significance.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *FloorExpr) Text() string {
	if expr.Significance == nil {
		return "FLOOR(" + expr.V.Text() + ")"
	}
	return "FLOOR(" + expr.V.Text() + "," + expr.Significance.Text() + ")"
}

func (expr *FloorExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Significance != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("FLOOR", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *FloorExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if n1 == 0 {
		return sqltypes.KindFloat64, 0.0, nil
	}

	var n2 float64 = 1
	if expr.Significance != nil {
		_, sign, err := expr.Significance.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n2, err = convertNumber(sign)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if n2 == 0 {
			return sqltypes.KindError, nil, ErrValue
		}
	}

	if n1 > 0 && n2 < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	f := math.Floor(n1/n2) * n2

	return sqltypes.KindFloat64, f, nil
}

func (expr *FloorExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Significance != nil {
		expr.Significance.Walk(walker)
	}
}

func (expr *FloorExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Significance.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type GreaterExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *GreaterExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *GreaterExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *GreaterExpr) Text() string {
	return "GREATER(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *GreaterExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" > ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *GreaterExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n1 > n2 {
		return sqltypes.KindBool, true, nil
	}

	return sqltypes.KindBool, false, nil
}

func (expr *GreaterExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *GreaterExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type GreaterEqExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *GreaterEqExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *GreaterEqExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *GreaterEqExpr) Text() string {
	return "GREATEREQ(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *GreaterEqExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" >= ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *GreaterEqExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n1 >= n2 {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *GreaterEqExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *GreaterEqExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type IntExpr struct {
	V ExprNode
}

func (expr *IntExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *IntExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *IntExpr) Text() string {
	return "INT(" + expr.V.Text() + ")"
}

func (expr *IntExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("FLOOR", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *IntExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	f := math.Floor(n)
	return sqltypes.KindFloat64, f, nil
}

func (expr *IntExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *IntExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type LessThanExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *LessThanExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LessThanExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *LessThanExpr) Text() string {
	return "LESSTHAN(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *LessThanExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" < ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *LessThanExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n1 < n2 {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *LessThanExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *LessThanExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type LessThanEqExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *LessThanEqExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LessThanEqExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindBool, nil
}

func (expr *LessThanEqExpr) Text() string {
	return "LESSTHANEQ(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *LessThanEqExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" <= ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *LessThanEqExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n1 <= n2 {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *LessThanEqExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *LessThanEqExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type LgExpr struct {
	V ExprNode
}

func (expr *LgExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LgExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LgExpr) Text() string {
	return "LG(" + expr.V.Text() + ")"
}

func (expr *LgExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("LOG10", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LgExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if n <= 0 {
		return sqltypes.KindError, nil, ErrValue
	}
	f := math.Log10(n)
	return sqltypes.KindFloat64, f, nil
}

func (expr *LgExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *LgExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type LnExpr struct {
	V ExprNode
}

func (expr *LnExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LnExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LnExpr) Text() string {
	return "LN(" + expr.V.Text() + ")"
}

func (expr *LnExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("LN", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LnExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if n <= 0 {
		return sqltypes.KindError, nil, ErrValue
	}
	f := math.Log(n)
	return sqltypes.KindFloat64, f, nil
}

func (expr *LnExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *LnExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type LogExpr struct {
	V    ExprNode
	Base ExprNode
}

func (expr *LogExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Base != nil {
		err := expr.Base.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *LogExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Base != nil {
		_, err := expr.Base.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LogExpr) Text() string {
	if expr.Base == nil {
		return "LOG(" + expr.V.Text() + ")"
	}
	return "LOG(" + expr.V.Text() + "," + expr.Base.Text() + ")"
}

func (expr *LogExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Base != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("LOG10", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LogExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if n <= 0 {
		return sqltypes.KindError, nil, ErrValue
	}
	var b float64 = 10
	if expr.Base != nil {
		_, v2, err := expr.Base.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		b, err = convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		if b <= 0 {
			return sqltypes.KindError, nil, ErrValue
		}
		// return infinity
		if b == 1 {
			return sqltypes.KindFloat64, math.Inf(0), nil
		}
	}
	f1 := math.Log10(n)
	f2 := math.Log10(b)

	return sqltypes.KindFloat64, f1 / f2, nil
}

func (expr *LogExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Base != nil {
		expr.Base.Walk(walker)
	}
}

func (expr *LogExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Base.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type ModExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *ModExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ModExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *ModExpr) Text() string {
	return "MOD(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *ModExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" % ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *ModExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n2 == 0 {
		return sqltypes.KindError, nil, ErrDivZero
	}
	f := math.Mod(math.Abs(n1), math.Abs(n2))
	if math.IsNaN(f) {
		return sqltypes.KindError, nil, ErrNaN
	}

	if n1/n2 >= 0 {
		return sqltypes.KindFloat64, f, nil
	}

	return sqltypes.KindFloat64, -f, nil
}

func (expr *ModExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *ModExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type MultiplyExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *MultiplyExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *MultiplyExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *MultiplyExpr) Text() string {
	return "MULTIPLY(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *MultiplyExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" * ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *MultiplyExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	f := n1 * n2
	return sqltypes.KindFloat64, f, nil
}

func (expr *MultiplyExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *MultiplyExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type OddExpr struct {
	V ExprNode
}

func (expr *OddExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *OddExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *OddExpr) Text() string {
	return "ODD(" + expr.V.Text() + ")"
}

func (expr *OddExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *OddExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	ceilNum := math.Ceil(n)
	if int64(ceilNum)%2 == 0 {
		return sqltypes.KindFloat64, ceilNum + 1, nil
	}
	return sqltypes.KindFloat64, ceilNum, nil
}

func (expr *OddExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *OddExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type PowerExpr struct {
	Base ExprNode
	V    ExprNode
}

func (expr *PowerExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Base.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *PowerExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Base.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *PowerExpr) Text() string {
	return "POWER(" + expr.Base.Text() + "," + expr.V.Text() + ")"
}

func (expr *PowerExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.Base)
	t2 := Translator(expr.V)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.Base)
		t2 = CastToDouble(expr.V)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" ^ ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *PowerExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.Base.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n1 == 0 && n2 == 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	f := math.Pow(n1, n2)
	return sqltypes.KindFloat64, f, nil
}

func (expr *PowerExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Base != nil {
		expr.Base.Walk(walker)
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *PowerExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.Base.CalcResultInfo().OperatedColumns, expr.V.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type RoundExpr struct {
	V      ExprNode
	Digits ExprNode
}

func (expr *RoundExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Digits != nil {
		err := expr.Digits.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *RoundExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Digits != nil {
		_, err := expr.Digits.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *RoundExpr) Text() string {
	if expr.Digits == nil {
		return "ROUND(" + expr.V.Text() + ")"
	}
	return "ROUND(" + expr.V.Text() + "," + expr.Digits.Text() + ")"
}

func (expr *RoundExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	buf.WriteString("ROUND(")
	kind1, err := t.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	if expr.Digits != nil {
		buf.WriteString(", ")
		kind2, err := CastToInteger(expr.Digits).Translate(info, buf)
		if err != nil {
			return kind2, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *RoundExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	var digit int32
	if expr.Digits != nil {
		_, v2, err := expr.Digits.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n2, err := convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		digit = int32(n2)
	}

	vDecimal := decimal.NewFromFloat(n1)
	resultFloat, _ := vDecimal.Round(digit).Float64()
	return sqltypes.KindFloat64, resultFloat, nil
}

func (expr *RoundExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Digits != nil {
		expr.Digits.Walk(walker)
	}
}

func (expr *RoundExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Digits.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type RoundDownExpr struct {
	V      ExprNode
	Digits ExprNode
}

func (expr *RoundDownExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Digits != nil {
		err := expr.Digits.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *RoundDownExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Digits != nil {
		_, err := expr.Digits.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *RoundDownExpr) Text() string {
	if expr.Digits == nil {
		return "ROUNDDOWN(" + expr.V.Text() + ")"
	}
	return "ROUNDDOWN(" + expr.V.Text() + "," + expr.Digits.Text() + ")"
}

func (expr *RoundDownExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *RoundDownExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	var digit int32
	if expr.Digits != nil {
		_, v2, err := expr.Digits.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n2, err := convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		digit = int32(n2)
	}

	decimalFloat := decimal.NewFromFloat(n1)
	resultFloat, _ := decimalFloat.RoundDown(digit).Float64()

	return sqltypes.KindFloat64, resultFloat, nil
}

func (expr *RoundDownExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Digits != nil {
		expr.Digits.Walk(walker)
	}
}

func (expr *RoundDownExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Digits.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type RoundUpExpr struct {
	V      ExprNode
	Digits ExprNode
}

func (expr *RoundUpExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Digits != nil {
		err := expr.Digits.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *RoundUpExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Digits != nil {
		_, err := expr.Digits.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *RoundUpExpr) Text() string {
	if expr.Digits == nil {
		return "ROUNDUP(" + expr.V.Text() + ")"
	}
	return "ROUNDUP(" + expr.V.Text() + "," + expr.Digits.Text() + ")"
}

func (expr *RoundUpExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *RoundUpExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	var digit int32
	if expr.Digits != nil {
		_, v2, err := expr.Digits.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n2, err := convertNumber(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		digit = int32(n2)
	}

	decimalFloat := decimal.NewFromFloat(n1)
	resultFloat, _ := decimalFloat.RoundUp(digit).Float64()

	return sqltypes.KindFloat64, resultFloat, nil
}

func (expr *RoundUpExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Digits != nil {
		expr.Digits.Walk(walker)
	}
}

func (expr *RoundUpExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V.CalcResultInfo().OperatedColumns, expr.Digits.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type SignExpr struct {
	V ExprNode
}

func (expr *SignExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *SignExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SignExpr) Text() string {
	return "SIGN(" + expr.V.Text() + ")"
}

func (expr *SignExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := CastToDouble(Tr("SIGN", t)).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SignExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n == 0 {
		return sqltypes.KindFloat64, 0.0, nil
	} else if n < 0 {
		return sqltypes.KindFloat64, -1.0, nil
	}
	return sqltypes.KindFloat64, 1.0, nil
}

func (expr *SignExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *SignExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type SqrtExpr struct {
	V ExprNode
}

func (expr *SqrtExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *SqrtExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SqrtExpr) Text() string {
	return "SQRT(" + expr.V.Text() + ")"
}

func (expr *SqrtExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToDouble(expr.V)
	}
	kind, err := Tr("SQRT", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SqrtExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	f := math.Sqrt(n)
	return sqltypes.KindFloat64, f, nil
}

func (expr *SqrtExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *SqrtExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type SubtractExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *SubtractExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *SubtractExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SubtractExpr) Text() string {
	return "SUBTRACT(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *SubtractExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" - ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *SubtractExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n1, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	f := n1 - n2

	return sqltypes.KindFloat64, f, nil
}

func (expr *SubtractExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *SubtractExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeNumber,
	}
}

type SumExpr struct {
	List *ExprList
}

func (expr *SumExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *SumExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *SumExpr) Text() string {
	return "SUM(" + expr.List.Text() + ")"
}

func (expr *SumExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	for i, item := range expr.List.List {
		if i > 0 {
			buf.WriteString(" + ")
		}

		t := Translator(item)
		if info.Language == "formula" {
			t = CastToDouble(item)
		}
		kind, err := t.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *SumExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var f float64
	for _, e := range expr.List.List {
		_, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v)
		if err != nil {
			continue
		}
		f = f + n
	}

	return sqltypes.KindFloat64, f, nil
}

func (expr *SumExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.List != nil {
		for _, e := range expr.List.List {
			e.Walk(walker)
		}
	}
}

func (expr *SumExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type UnEqualExpr struct {
	V1       ExprNode
	V2       ExprNode
	binaryOp *BinaryOpExpr
}

func (expr *UnEqualExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V1.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.V2.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	expr.binaryOp = &BinaryOpExpr{Op: NE, L: expr.V1, R: expr.V2}
	return nil
}

func (expr *UnEqualExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V1.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.V2.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	expr.binaryOp = &BinaryOpExpr{Op: NE, L: expr.V1, R: expr.V2}
	return sqltypes.KindBool, nil
}

func (expr *UnEqualExpr) Text() string {
	return "UNEQUAL(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *UnEqualExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToDouble(expr.V1)
		t2 = CastToDouble(expr.V2)
	}
	buf.WriteString("(")
	kind1, err := t1.Translate(info, buf)
	if err != nil {
		return kind1, err
	}
	buf.WriteString(" <> ")
	kind2, err := t2.Translate(info, buf)
	if err != nil {
		return kind2, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *UnEqualExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	return expr.binaryOp.Eval(row, formulas)
}

func (expr *UnEqualExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V1 != nil {
		expr.V1.Walk(walker)
	}
	if expr.V2 != nil {
		expr.V2.Walk(walker)
	}
}

func (expr *UnEqualExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeBool,
	}
}
