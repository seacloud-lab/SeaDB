package parser

import (
	"bytes"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/shopspring/decimal"
	"golang.org/x/exp/utf8string"
)

type ConcatenateExpr struct {
	List *ExprList
}

func (expr *ConcatenateExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	for _, e := range expr.List.List {
		err := e.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *ConcatenateExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	for _, e := range expr.List.List {
		_, err := e.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindString, nil
}

func (expr *ConcatenateExpr) Text() string {
	return "CONCATENATE(" + expr.List.Text() + ")"
}

func (expr *ConcatenateExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	for i, item := range expr.List.List {
		if i != 0 {
			buf.WriteString(" || ")
		}
		t := Translator(item)
		if info.Language == "formula" {
			t = CastToVarchar(item)
		}
		kind, err := t.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *ConcatenateExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var str string
	for _, e := range expr.List.List {
		kind, v, err := e.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		elem, err := formatForConcatenate(kind, v, e)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		str = str + elem
	}
	return sqltypes.KindString, str, nil
}

func (expr *ConcatenateExpr) Walk(walker Walker) {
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

func (expr *ConcatenateExpr) CalcResultInfo() ResultInfo {
	keys := make([]string, 0)
	for _, l := range expr.List.List {
		keys = append(keys, l.CalcResultInfo().OperatedColumns...)
	}
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeString,
	}
}

type ExactExpr struct {
	V1 ExprNode
	V2 ExprNode
}

func (expr *ExactExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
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

func (expr *ExactExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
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

func (expr *ExactExpr) Text() string {
	return "EXACT(" + expr.V1.Text() + "," + expr.V2.Text() + ")"
}

func (expr *ExactExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.V1)
	t2 := Translator(expr.V2)
	if info.Language == "formula" {
		t1 = CastToVarchar(expr.V1)
		t2 = CastToVarchar(expr.V2)
	}
	buf.WriteString("(")
	kind, err := t1.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" = ")
	kind, err = t2.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *ExactExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	k1, v1, err := expr.V1.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	k2, v2, err := expr.V2.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if k1 != k2 {
		return sqltypes.KindError, nil, ErrValue
	}

	if v1 == v2 {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *ExactExpr) Walk(walker Walker) {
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

func (expr *ExactExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(expr.V1.CalcResultInfo().OperatedColumns, expr.V2.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeBool,
	}
}

type FindExpr struct {
	Find ExprNode
	Src  ExprNode
	Pos  ExprNode
}

func (expr *FindExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Find.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Src != nil {
		err := expr.Src.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	if expr.Pos != nil {
		err := expr.Pos.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *FindExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Find.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Src != nil {
		_, err := expr.Src.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	if expr.Pos != nil {
		_, err := expr.Pos.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindFloat64, nil
}

func (expr *FindExpr) Text() string {
	if expr.Src == nil {
		return "FIND(" + expr.Find.Text() + ")"
	} else if expr.Pos == nil {
		return "FIND(" + expr.Find.Text() + "," + expr.Src.Text() + ")"
	}
	return "FIND(" + expr.Find.Text() + "," + expr.Src.Text() + "," + expr.Pos.Text() + ")"
}

func (expr *FindExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Src == nil || expr.Pos != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		t1 := Translator(expr.Src)
		t2 := Translator(expr.Find)
		if i.Language == "formula" {
			t1 = CastToVarchar(expr.Src)
			t2 = CastToVarchar(expr.Find)
		}
		b.WriteString("INSTR(")
		kind, err := t1.Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = t2.Translate(i, b)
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

func (expr *FindExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.Find.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	find, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if expr.Src == nil {
		return sqltypes.KindString, "", nil
	}

	_, v2, err := expr.Src.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	src, err := convertString(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	pos := 0
	if expr.Pos != nil {
		_, v3, err := expr.Pos.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v3)
		if err != nil {
			return sqltypes.KindError, nil, err
		} else {
			if n == 0 {
				return sqltypes.KindError, nil, ErrValue
			}
			pos = int(n) - 1
		}
	}

	if pos < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	value, err := findIndex(src, find, pos)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return value.K, value.V, nil
}

func findIndex(src, find string, pos int) (*ValueExpr, error) {
	if find == "" && src != "" {
		return &ValueExpr{K: sqltypes.KindFloat64, V: float64(pos + 1)}, nil
	} else if src == "" {
		return nil, ErrValue
	}

	str := utf8string.NewString(src)
	length := str.RuneCount()

	if pos > length {
		src = ""
	} else {
		src = str.Slice(pos, length)
	}

	index := utf8Index(src, find)
	if index < 0 {
		return nil, ErrValue
	}
	index = index + pos + 1

	return &ValueExpr{K: sqltypes.KindFloat64, V: float64(index)}, nil
}

func utf8Index(str, substr string) int {
	asciiPos := strings.Index(str, substr)
	if asciiPos == -1 || asciiPos == 0 {
		return asciiPos
	}

	pos := 0
	totalSize := 0
	reader := strings.NewReader(str)

	for {
		_, size, err := reader.ReadRune()
		if err != nil {
			return -1
		}
		totalSize += size
		pos++
		if totalSize == asciiPos {
			break
		}
	}

	return pos
}

func (expr *FindExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Find != nil {
		expr.Find.Walk(walker)
	}
	if expr.Src != nil {
		expr.Src.Walk(walker)
	}
	if expr.Pos != nil {
		expr.Pos.Walk(walker)
	}
}

func (expr *FindExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: collectOperatedColumns(expr.Find, expr.Src, expr.Pos),
		ResultType:      ResultTypeNumber,
	}
}

type LenExpr struct {
	V ExprNode
}

func (expr *LenExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LenExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LenExpr) Text() string {
	return "LEN(" + expr.V.Text() + ")"
}

func (expr *LenExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	kind, err := CastToDouble(Tr("LENGTH", t)).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *LenExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	utf8Str := utf8string.NewString(str)
	l := utf8Str.RuneCount()
	return sqltypes.KindFloat64, float64(l), nil
}

func (expr *LenExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *LenExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type LeftExpr struct {
	V     ExprNode
	Count ExprNode
}

func (expr *LeftExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Count != nil {
		err := expr.Count.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *LeftExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Count != nil {
		_, err := expr.Count.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindString, nil
}

func (expr *LeftExpr) Text() string {
	if expr.Count == nil {
		return "LEFT(" + expr.V.Text() + ")"
	}
	return "LEFT(" + expr.V.Text() + "," + expr.Count.Text() + ")"
}

func (expr *LeftExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	buf.WriteString("LEFT(")
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	if expr.Count != nil {
		kind, err := CastToInteger(expr.Count).Translate(info, buf)
		if err != nil {
			return kind, err
		}
	} else {
		buf.WriteString("1")
	}
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *LeftExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	str, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if expr.Count == nil {
		if len(str) != 0 {
			return sqltypes.KindString, string(str[0]), nil
		}
		return sqltypes.KindString, "", nil
	}

	_, v2, err := expr.Count.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	count, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	utf8Str := utf8string.NewString(str)
	length := utf8Str.RuneCount()
	if int(count) >= length {
		return sqltypes.KindString, str, nil
	} else if count == 0 {
		return sqltypes.KindString, "", nil
	} else if count < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	return sqltypes.KindString, utf8Str.Slice(0, int(count)), nil
}

func (expr *LeftExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
}

func (expr *LeftExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: collectOperatedColumns(expr.V, expr.Count),
		ResultType:      ResultTypeString,
	}
}

type LowerExpr struct {
	V ExprNode
}

func (expr *LowerExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *LowerExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *LowerExpr) Text() string {
	return "LOWER(" + expr.V.Text() + ")"
}

func (expr *LowerExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	kind, err := Tr("LOWER", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindString, nil
}

func (expr *LowerExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	str, err := convertString(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	str = strings.ToLower(str)
	return sqltypes.KindString, str, nil
}

func (expr *LowerExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *LowerExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeString,
	}
}

type MidExpr struct {
	V     ExprNode
	Pos   ExprNode
	Count ExprNode
}

func (expr *MidExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Pos.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Count.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *MidExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Pos.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Count.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *MidExpr) Text() string {
	return "MID(" + expr.V.Text() + "," + expr.Pos.Text() + "," + expr.Count.Text() + ")"
}

func (expr *MidExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	buf.WriteString("SUBSTR(")
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	kind, err = CastToInteger(expr.Pos).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	kind, err = CastToInteger(expr.Count).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *MidExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.Pos.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	pos := int(n2) - 1
	if pos < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	_, v3, err := expr.Count.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	count, err := convertNumber(v3)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if count < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	utf8Str := utf8string.NewString(str)
	length := utf8Str.RuneCount()

	if pos >= length {
		return sqltypes.KindString, "", nil
	}

	if int(count) >= length-pos {
		return sqltypes.KindString, utf8Str.Slice(pos, length), nil
	}

	return sqltypes.KindString, utf8Str.Slice(pos, pos+int(count)), nil
}

func (expr *MidExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Pos != nil {
		expr.Pos.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
}

func (expr *MidExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: append(append(expr.V.CalcResultInfo().OperatedColumns, expr.Pos.CalcResultInfo().OperatedColumns...), expr.Count.CalcResultInfo().OperatedColumns...),
		ResultType:      ResultTypeString,
	}
}

type ReplaceExpr struct {
	Src   ExprNode
	Pos   ExprNode
	Count ExprNode
	Dst   ExprNode
}

func (expr *ReplaceExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Src.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Pos.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Count.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Dst.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ReplaceExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Src.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Pos.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Count.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Dst.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *ReplaceExpr) Text() string {
	return "REPLACE(" + expr.Src.Text() + "," + expr.Pos.Text() + "," + expr.Count.Text() + "," + expr.Dst.Text() + ")"
}

func (expr *ReplaceExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t1 := Translator(expr.Src)
	t2 := Translator(expr.Dst)
	if info.Language == "formula" {
		t1 = CastToVarchar(expr.Src)
		t2 = CastToVarchar(expr.Dst)
	}
	buf.WriteString("CONCAT(ARRAY_SLICE(")
	kind, err := t1.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", 1, ")
	kind, err = CastToInteger(expr.Pos).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" - 1), ")
	kind, err = t2.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ARRAY_SLICE(")
	kind, err = t1.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	kind, err = CastToInteger(expr.Pos).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" + ")
	kind, err = CastToInteger(expr.Count).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", -1))")
	return sqltypes.KindString, nil
}

func (expr *ReplaceExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.Src.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	src, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.Pos.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n2, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	pos := int(n2)

	_, v3, err := expr.Count.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n3, err := convertNumber(v3)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	count := int(n3)

	_, v4, err := expr.Dst.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	dst, err := convertString(v4)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	utf8Str := utf8string.NewString(src)
	length := utf8Str.RuneCount()
	if pos < 1 {
		return sqltypes.KindError, nil, ErrValue
	}
	if pos >= length+1 {
		pos = length + 1
	}
	if count == 0 {
		if pos >= length+1 {
			newStr := src + dst
			return sqltypes.KindString, newStr, nil
		}
		newStr := utf8Str.Slice(0, pos-1) + dst + utf8Str.Slice(pos-1, length)
		return sqltypes.KindString, newStr, nil
	} else if count < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	var replaceStr string
	if count > 0 {
		if pos-1+count < length {
			replaceStr = utf8Str.Slice(pos-1, pos-1+count)
		} else if pos-1 < length {
			replaceStr = utf8Str.Slice(pos-1, length)
		}
	}
	newStr := strings.Replace(src, replaceStr, dst, 1)
	return sqltypes.KindString, newStr, nil
}

func (expr *ReplaceExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Src != nil {
		expr.Src.Walk(walker)
	}
	if expr.Pos != nil {
		expr.Pos.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
	if expr.Dst != nil {
		expr.Dst.Walk(walker)
	}
}

func (expr *ReplaceExpr) CalcResultInfo() ResultInfo {
	keys := append(expr.Src.CalcResultInfo().OperatedColumns, expr.Pos.CalcResultInfo().OperatedColumns...)
	keys = append(keys, expr.Count.CalcResultInfo().OperatedColumns...)
	keys = append(keys, expr.Dst.CalcResultInfo().OperatedColumns...)

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeString,
	}
}

type ReptExpr struct {
	V     ExprNode
	Count ExprNode
}

func (expr *ReptExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Count.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ReptExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Count.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *ReptExpr) Text() string {
	return "REPT(" + expr.V.Text() + "," + expr.Count.Text() + ")"
}

func (expr *ReptExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	buf.WriteString("REPEAT(")
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	kind, err = CastToInteger(expr.Count).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *ReptExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.Count.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n == 0 {
		return sqltypes.KindString, "", nil
	} else if n < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	newStr := strings.Repeat(str, int(n))

	return sqltypes.KindString, newStr, nil
}

func (expr *ReptExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
}

func (expr *ReptExpr) CalcResultInfo() ResultInfo {
	keys := collectOperatedColumns(expr.V, expr.Count)
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeString,
	}
}

type RightExpr struct {
	V     ExprNode
	Count ExprNode
}

func (expr *RightExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Count != nil {
		expr.Count.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *RightExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Count != nil {
		expr.Count.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindString, nil
}

func (expr *RightExpr) Text() string {
	if expr.Count == nil {
		return "RIGHT(" + expr.V.Text() + ")"
	}
	return "RIGHT(" + expr.V.Text() + "," + expr.Count.Text() + ")"
}

func (expr *RightExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	buf.WriteString("RIGHT(")
	kind, err := t.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(", ")
	if expr.Count != nil {
		kind, err := CastToInteger(expr.Count).Translate(info, buf)
		if err != nil {
			return kind, err
		}
	} else {
		buf.WriteString("1")
	}
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *RightExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if expr.Count == nil {
		if len(str) != 0 {
			return sqltypes.KindString, str[len(str)-1:], nil
		}
		return sqltypes.KindString, "", nil
	}

	_, v2, err := expr.Count.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if n == 0 {
		return sqltypes.KindString, "", nil
	} else if n < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	utf8Str := utf8string.NewString(str)
	length := utf8Str.RuneCount()
	start := length - int(n)
	if start < 0 {
		return sqltypes.KindString, utf8Str.String(), nil
	}

	return sqltypes.KindString, utf8Str.Slice(start, length), nil
}

func (expr *RightExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Count != nil {
		expr.Count.Walk(walker)
	}
}

func (expr *RightExpr) CalcResultInfo() ResultInfo {
	keys := collectOperatedColumns(expr.V, expr.Count)
	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeString,
	}
}

type SearchExpr struct {
	Find ExprNode
	Src  ExprNode
	Pos  ExprNode
}

func (expr *SearchExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.Find.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Src.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Pos != nil {
		err = expr.Pos.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}

	return nil
}

func (expr *SearchExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.Find.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Src.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Pos != nil {
		_, err = expr.Pos.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}

	return sqltypes.KindFloat64, nil
}

func (expr *SearchExpr) Text() string {
	if expr.Pos != nil {
		return "SEARCH(" + expr.Find.Text() + "," + expr.Src.Text() + "," + expr.Pos.Text() + ")"
	}
	return "SEARCH(" + expr.Find.Text() + "," + expr.Src.Text() + ")"
}

func (expr *SearchExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Pos != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t := CastToDouble(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		t1 := Translator(expr.Src)
		t2 := Translator(expr.Find)
		if i.Language == "formula" {
			t1 = CastToVarchar(expr.Src)
			t2 = CastToVarchar(expr.Find)
		}
		b.WriteString("INSTR(")
		kind, err := Tr("LOWER", t1).Translate(i, b)
		if err != nil {
			return kind, err
		}
		b.WriteString(", ")
		kind, err = Tr("LOWER", t2).Translate(i, b)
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

func (expr *SearchExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.Find.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	find, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v2, err := expr.Src.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	src, err := convertString(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	pos := 0
	if expr.Pos != nil {
		_, v3, err := expr.Pos.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v3)
		if err != nil {
			return sqltypes.KindError, nil, err
		} else {
			if n == 0 {
				return sqltypes.KindError, nil, ErrValue
			}
			pos = int(n) - 1
		}
	}

	if pos < 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	find = strings.ToLower(find)
	src = strings.ToLower(src)

	value, err := findIndex(src, find, pos)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return value.K, value.V, nil
}

func (expr *SearchExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.Find != nil {
		expr.Find.Walk(walker)
	}
	if expr.Src != nil {
		expr.Src.Walk(walker)
	}
	if expr.Pos != nil {
		expr.Pos.Walk(walker)
	}
}

func (expr *SearchExpr) CalcResultInfo() ResultInfo {
	keys := append(expr.Find.CalcResultInfo().OperatedColumns, expr.Src.CalcResultInfo().OperatedColumns...)
	if expr.Pos != nil {
		keys = append(keys, expr.Pos.CalcResultInfo().OperatedColumns...)
	}

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeNumber,
	}
}

type SubstituteExpr struct {
	V     ExprNode
	Old   ExprNode
	New   ExprNode
	Index ExprNode
}

func (expr *SubstituteExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Old.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.New.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Index != nil {
		err := expr.Index.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *SubstituteExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.Old.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	_, err = expr.New.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Index != nil {
		_, err := expr.Index.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindString, nil
}

func (expr *SubstituteExpr) Text() string {
	if expr.Index == nil {
		return "SUBSTITUTE(" + expr.V.Text() + "," + expr.Old.Text() + "," + expr.New.Text() + ")"
	}
	return "SUBSTITUTE(" + expr.V.Text() + "," + expr.Old.Text() + "," + expr.New.Text() + "," + expr.Index.Text() + ")"
}

func (expr *SubstituteExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Index != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	t1 := Translator(expr.V)
	t2 := Translator(expr.Old)
	t3 := Translator(expr.New)
	if info.Language == "formula" {
		t1 = CastToVarchar(expr.V)
		t2 = CastToVarchar(expr.Old)
		t3 = CastToVarchar(expr.New)
	}
	kind, err := Tr("REPLACE", t1, t2, t3).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindString, nil
}

func (expr *SubstituteExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	// Replace the index old string with new string.
	replaceAll := false
	index := 0
	if expr.Index != nil {
		_, v4, err := expr.Index.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		n, err := convertNumber(v4)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		index = int(n)
	} else {
		replaceAll = true
		index = 1
	}
	if index <= 0 {
		return sqltypes.KindError, nil, ErrValue
	}

	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	src, err := convertString(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if src == "" {
		return sqltypes.KindString, src, nil
	}

	_, v2, err := expr.Old.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	oldStr, err := convertString(v2)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	_, v3, err := expr.New.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	newStr, err := convertString(v3)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	if !strings.Contains(src, oldStr) {
		return sqltypes.KindString, src, nil
	}

	strs := strings.Split(src, oldStr)
	if replaceAll {
		newStr := strings.Join(strs, newStr)
		return sqltypes.KindString, newStr, nil
	}

	if len(strs)-1 < index {
		return sqltypes.KindString, src, nil
	}

	var builder strings.Builder
	for i := 0; i < len(strs); i++ {
		builder.WriteString(strs[i])
		if i == index-1 {
			builder.WriteString(newStr)
		} else if i == len(strs)-1 {
		} else {
			builder.WriteString(oldStr)
		}
	}

	return sqltypes.KindString, builder.String(), nil
}

func (expr *SubstituteExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Old != nil {
		expr.Old.Walk(walker)
	}
	if expr.New != nil {
		expr.New.Walk(walker)
	}
	if expr.Index != nil {
		expr.Index.Walk(walker)
	}
}

func (expr *SubstituteExpr) CalcResultInfo() ResultInfo {
	keys := append(expr.V.CalcResultInfo().OperatedColumns, expr.Old.CalcResultInfo().OperatedColumns...)
	keys = append(keys, expr.New.CalcResultInfo().OperatedColumns...)
	keys = append(keys, collectOperatedColumns(expr.Index)...)

	return ResultInfo{
		OperatedColumns: keys,
		ResultType:      ResultTypeString,
	}
}

type TExpr struct {
	V ExprNode
}

func (expr *TExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *TExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *TExpr) Text() string {
	return "T(" + expr.V.Text() + ")"
}

func (expr *TExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *TExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	k, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if k != sqltypes.KindString && k != sqltypes.KindSlice {
		return sqltypes.KindString, "", nil
	} else if k == sqltypes.KindSlice {
		slice, ok := v.(*sqltypes.SQLSlice)
		if !ok {
			return sqltypes.KindString, "", nil
		}
		if slice.ElmtKind != sqltypes.KindString {
			return sqltypes.KindString, "", nil
		}
	}
	str, err := convertString(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	return sqltypes.KindString, str, nil
}

func (expr *TExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *TExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeString,
	}
}

type TextExpr struct {
	V      ExprNode
	Format ExprNode
}

func (expr *TextExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	if expr.Format != nil {
		err := expr.Format.Check(tblID, kvBase, refs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (expr *TextExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if expr.Format != nil {
		_, err := expr.Format.SQLCheck(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
	}
	return sqltypes.KindString, nil
}

func (expr *TextExpr) Text() string {
	if expr.Format == nil {
		return "TEXT(" + expr.V.Text() + ")"
	}
	return "TEXT(" + expr.V.Text() + "," + expr.Format.Text() + ")"
}

func (expr *TextExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Format != nil {
		return sqltypes.KindError, ErrNotSupported
	}

	kind, err := CastToVarchar(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindString, nil
}

func (expr *TextExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v1, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if v1 == nil {
		return sqltypes.KindString, "", nil
	}
	value, err := convertNumber(v1)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	format := "number"
	if expr.Format != nil {
		_, v2, err := expr.Format.Eval(row, formulas)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		str, err := convertString(v2)
		if err != nil {
			return sqltypes.KindError, nil, err
		}

		format = str
	}

	str := formatNumber(value, format)
	return sqltypes.KindString, str, nil
}

func (expr *TextExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
	if expr.Format != nil {
		expr.Format.Walk(walker)
	}
}

func (expr *TextExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: collectOperatedColumns(expr.V, expr.Format),
		ResultType:      ResultTypeString,
	}
}

type TrimExpr struct {
	V ExprNode
}

func (expr *TrimExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *TrimExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *TrimExpr) Text() string {
	return "TRIM(" + expr.V.Text() + ")"
}

func (expr *TrimExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	kind, err := Tr("TRIM", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindString, nil
}

var (
	whiteSpaceReg = regexp.MustCompile(` +`)
)

func (expr *TrimExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str = whiteSpaceReg.ReplaceAllString(str, " ")
	str = strings.Trim(str, " ")
	return sqltypes.KindString, str, nil
}

func (expr *TrimExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *TrimExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeString,
	}
}

type UpperExpr struct {
	V ExprNode
}

func (expr *UpperExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *UpperExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *UpperExpr) Text() string {
	return "UPPER(" + expr.V.Text() + ")"
}

func (expr *UpperExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	t := Translator(expr.V)
	if info.Language == "formula" {
		t = CastToVarchar(expr.V)
	}
	kind, err := Tr("UPPER", t).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindString, nil
}

func (expr *UpperExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str, err := convertString(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	str = strings.ToUpper(str)
	return sqltypes.KindString, str, nil
}

func (expr *UpperExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *UpperExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeString,
	}
}

type ValueKwdExpr struct {
	V ExprNode
}

func (expr *ValueKwdExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ValueKwdExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat64, nil
}

func (expr *ValueKwdExpr) Text() string {
	return "VALUE(" + expr.V.Text() + ")"
}

func (expr *ValueKwdExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	kind, err := CastToDouble(expr.V).Translate(info, buf)
	if err != nil {
		return kind, err
	}
	return sqltypes.KindFloat64, nil
}

var valueExprReg, _ = regexp.Compile(`[^.\+\-\d\%]`)

func (expr *ValueKwdExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if str, ok := v.(string); ok {
		v = valueExprReg.ReplaceAllString(str, "")
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindFloat64, 0, nil
	}
	return sqltypes.KindFloat64, n, nil
}

func (expr *ValueKwdExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ValueKwdExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
		ResultType:      ResultTypeNumber,
	}
}

type RowIdExpr struct {
	tbId string
}

func (expr *RowIdExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	return nil
}

func (expr *RowIdExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	return sqltypes.KindString, nil
}

func (expr *RowIdExpr) Text() string {
	return "ROWID()"
}

func (expr *RowIdExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	buf.WriteString(expr.tbId)
	buf.WriteString("._id")
	buf.WriteString(")")
	return sqltypes.KindString, nil
}

func (expr *RowIdExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	if _, ok := row.(*sqltypes.JointRow); ok {
		return sqltypes.KindString, "", nil
	}
	str, _ := row.Get("_id").(string)
	return sqltypes.KindString, str, nil
}

func (expr *RowIdExpr) Walk(walker Walker) {
	walker(expr)
}

func (expr *RowIdExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType: ResultTypeString,
	}
}

// Column values retain their display formats when used in string concatenation.
func formatForConcatenate(kind sqltypes.Kind, value any, node ExprNode) (string, error) {
	var column *sqltypes.Column
	switch e := node.(type) {
	case *ColumnNameExpr:
		column = e.column
	case *IfExpr:
		if e.resultIndex == 1 {
			return formatForConcatenate(kind, value, e.V1)
		}
		if e.resultIndex == 2 {
			return formatForConcatenate(kind, value, e.V2)
		}
	case *IfsExpr:
		if e.resultIndex != 0 {
			return formatForConcatenate(kind, value, e.List.List[e.resultIndex])
		}
	case *SwitchExpr:
		if e.resultIndex != -1 {
			return formatForConcatenate(kind, value, e.List.List[e.resultIndex])
		}
	}

	var isNumber bool
	var formatData map[string]any
	if column != nil {
		colType, data := column.RealColumnTypeAndData()
		formatData, _ = data.(map[string]any)

		// Compatible with simple formulas that reference only one column
		isNumberFormula := false
		if colType == "formula" {
			if resultType, ok := formatData["result_type"].(string); ok {
				isNumberFormula = resultType == "float64"
			}
		}
		isNumber = colType == "float64" || isNumberFormula
	}
	return FormatForConcatenate(kind, value, isNumber, formatData)
}

func FormatForConcatenate(kind sqltypes.Kind, value any, isNumber bool, formatMap map[string]any) (string, error) {
	if value == nil {
		return "", nil
	}
	result := ""
	switch kind {
	case sqltypes.KindDuration:
		num, err := convertNumber(value)
		if err != nil {
			return result, err
		}
		result = getDurationDisplayString(num, formatMap)
	case sqltypes.KindFloat64:
		num, err := convertNumber(value)
		if err != nil {
			return result, err
		}
		format := "number"
		if len(formatMap) == 0 {
			result = formatNumber(num, format)
			return result, nil
		}

		precision := 2
		var enablePrecision bool
		thousandsSign := ""
		decimalSign := "decimal"

		if isNumber {
			if f, ok := formatMap["format"].(string); ok {
				format = f
			}
			if p, ok := formatMap["precision"].(float64); ok {
				precision = int(p)
			}

			precision, enablePrecision = checkPrecision(precision, formatMap)

			if t, ok := formatMap["thousands"].(string); ok {
				thousandsSign = t
			}
			if dec, ok := formatMap["decimal"].(string); ok {
				decimalSign = dec
			}
		}

		// for percentage, it should be multiplied by 100 before rounding.
		if format == "percent" {
			num = num * 100
		}
		result = deformationNumberFormat(num, enablePrecision, precision, decimalSign, thousandsSign)

		if format == "custom_currency" {
			customSign := ""
			customPosition := "after"
			if s, ok := formatMap["currency_symbol"].(string); ok {
				customSign = s
			}
			if p, ok := formatMap["currency_symbol_position"].(string); ok {
				customPosition = p
			}
			result = combineSignCustom(result, customSign, customPosition)
		} else {
			result = combineSign(result, format)
		}
	case sqltypes.KindTime:
		if v, ok := value.(sqltypes.Time); ok {
			// use the time's format
			return v.ConvertString(), nil
		}
	default:
		r, err := convertString(value)
		if err != nil {
			return result, err
		}
		result = r
	}
	return result, nil
}

func getDurationDisplayString(duration float64, formats map[string]any) string {
	duration_format, _ := formats["duration_format"].(string)
	if duration_format == "" {
		duration_format = "h:mm"
	}
	if !slices.Contains(DURATION_FORMATS, duration_format) {
		return ""
	}
	if duration == 0 {
		return DURATION_ZERO_DISPLAY[duration_format]
	}

	positiveValue := math.Abs(duration)
	if !strings.Contains(duration_format, ".") {
		positiveValue = math.Round(positiveValue)
	}

	positiveValue = getMathRoundedDuration(positiveValue, duration_format)
	decimalParts := strings.Split(fmt.Sprint(positiveValue), ".")
	decimalPartsLen := len(decimalParts)
	var decimal int
	if decimalPartsLen > 1 {
		v, _ := strconv.ParseInt(decimalParts[decimalPartsLen-1], 10, 64)
		decimal = int(v)
	}

	decimalDigits := DURATION_DECIMAL_DIGITS[duration_format]
	decimalSuffix := getDurationDecimalSuffix(duration_format, decimal)
	hours := int(positiveValue / 3600)
	minutes := int((positiveValue - float64(hours)*3600) / 60)
	var displayString string
	if duration < 0 {
		displayString = "-"
	} else {
		displayString = ""
	}

	if duration_format == "h:mm" {
		var minutesStr string
		if minutes <= 9 {
			minutesStr = fmt.Sprintf("0%d", minutes)
		} else {
			minutesStr = fmt.Sprintf("%d", minutes)
		}
		displayString += fmt.Sprintf("%d:%s", hours, minutesStr)
		return displayString
	}

	seconds, _ := strconv.ParseFloat(fmt.Sprintf("%*.f", decimalDigits, positiveValue-float64(hours)*3600-float64(minutes)*60), 64)
	var minuteStr string
	if minutes > 9 {
		minuteStr = fmt.Sprintf("%d", minutes)
	} else {
		minuteStr = fmt.Sprintf("0%d", minutes)
	}
	var secondStr string
	if seconds > 9 {
		secondStr = fmt.Sprintf("%d", int(seconds))
	} else {
		secondStr = fmt.Sprintf("0%f", seconds)
	}

	displayString += fmt.Sprintf("%d:%s:%s%s", hours, minuteStr, secondStr, decimalSuffix)
	return displayString
}

var (
	DURATION_FORMATS = []string{
		"h:mm",
		"h:mm:ss",
		"h:mm:ss.s",
		"h:mm:ss.ss",
		"h:mm:ss.sss",
	}
	DURATION_ZERO_DISPLAY = map[string]string{
		"h:mm":        "0:00",
		"h:mm:ss":     "0:00",
		"h:mm:ss.s":   "0:00.0",
		"h:mm:ss.ss":  "0:00.00",
		"h:mm:ss.sss": "0:00.000",
	}
	DURATION_DECIMAL_DIGITS = map[string]int{
		"h:mm":        0,
		"h:mm:ss":     0,
		"h:mm:ss.s":   1,
		"h:mm:ss.ss":  2,
		"h:mm:ss.sss": 3,
	}
)

func getMathRoundedDuration(num float64, duration_format string) float64 {
	decimalDigits := DURATION_DECIMAL_DIGITS[duration_format]
	if decimalDigits < 1 {
		return num
	}
	ratio := math.Pow(10, float64(decimalDigits))

	return math.Round(num*ratio) / ratio
}

func getDurationDecimalSuffix(duration_format string, decimal int) string {
	if duration_format == "h:mm:ss.s" {
		if decimal == 0 {
			return ".0"
		}
		return ""
	}
	if duration_format == "h:mm:ss.ss" {
		if decimal == 0 {
			return ".00"
		}
		if decimal < 10 {
			return "0"
		}
		return ""
	}
	if duration_format == "h:mm:ss.sss" {
		if decimal == 0 {
			return ".000"
		}
		if decimal < 10 {
			return "00"
		}
		if decimal < 100 {
			return "0"
		}
	}
	return ""
}

func checkPrecision(input int, option map[string]interface{}) (int, bool) {
	// if disable precision set the value zero.
	enablePrecisionVal, ok := option["enable_precision"]
	var enablePrecision bool
	if !ok {
		return 0, false
	}
	enablePrecision, ok = enablePrecisionVal.(bool)
	if !ok {
		return 0, false
	}
	if enablePrecision {
		return input, true
	}
	return 0, false
}

func deformationNumberFormat(value float64, enablePrecision bool, precision int, decimalSign, thousandsSign string) string {
	var str string
	if enablePrecision {
		floatFmt := "%." + strconv.Itoa(precision) + "f"
		f, _ := decimal.NewFromFloat(value).Round(int32(precision)).Float64()
		str = fmt.Sprintf(floatFmt, f)
	} else {
		str = strconv.FormatFloat(value, 'g', -1, 64)
	}

	if decimalSign == "dot" && thousandsSign == "no" {
		return str
	}
	switch decimalSign {
	case "comma":
		decimalSign = ","
	default:
		decimalSign = "."
	}

	switch thousandsSign {
	case "space":
		thousandsSign = " "
	case "dot":
		thousandsSign = "."
	default:
		thousandsSign = ""
	}

	floatStrSlice := strings.Split(str, ".")
	floatStrSlice[0] = thousandsTrans(floatStrSlice[0], thousandsSign)
	return strings.Join(floatStrSlice, decimalSign)
}

func thousandsTrans(source, sign string) string {
	if sign == "" {
		return source
	}
	negative := false
	if source[0] == '-' {
		negative = true
		source = source[1:]
	}
	count := len(source)
	addSCount := count / 3
	var cache []string
	if count%3 != 0 {
		cache = make([]string, addSCount+1)
	} else {
		cache = make([]string, addSCount)
	}
	for i := len(cache) - 1; i >= 0; i-- {
		sp := len(source) - 3
		if sp < 0 {
			cache[i] = source
		} else {
			cache[i] = source[len(source)-3:]
			source = source[:len(source)-3]
		}
	}
	result := strings.Join(cache, sign)
	if negative {
		result = "-" + result
	}
	return result
}

func combineSignCustom(source, customSign, position string) string {
	if position == "after" {
		return fmt.Sprintf("%s%s", source, customSign)
	} else {
		return fmt.Sprintf("%s%s", customSign, source)
	}
}

func combineSign(value string, format string) string {
	var str string
	switch format {
	case "percent":
		str = value + "%"
	case "yuan":
		str = fmt.Sprintf("¥ %s", value)
	case "dollar":
		str = fmt.Sprintf("$ %s", value)
	case "euro":
		str = fmt.Sprintf("€ %s", value)
	default:
		str = fmt.Sprint(value)
	}
	return str
}

func formatNumber(value float64, format string) string {
	var str string
	switch format {
	case "number":
		str = decimal.NewFromFloat(value).Round(8).String()
	case "percent":
		str = fmt.Sprint(value * 100)
		str += "%"
	case "yuan":
		value = math.Floor(value * 100)
		str = fmt.Sprintf("¥%f", value/100)
	case "dollar":
		value = math.Floor(value * 100)
		str = fmt.Sprintf("$%f", value/100)
	case "euro":
		value = math.Floor(value * 100)
		str = fmt.Sprintf("€%f", value/100)
	case "custom_currency":
		value = math.Floor(value * 100)
		str = fmt.Sprintf("%f", value/100)
	default:
		str = fmt.Sprint(value)
	}
	return str
}
