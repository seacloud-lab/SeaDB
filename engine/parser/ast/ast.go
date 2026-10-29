package ast

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

type OpCode int

const (
	Mul OpCode = iota + 1
	Div
	Mod
	Plus
	Minus
	BitNeg
	LeftShift
	RightShift
	And
	Or
	GE
	GT
	LE
	LT
	NE
	EQ
)

const (
	NoJoin JoinType = iota
	InnerJoin
	LeftJoin
)

type JoinType int

/*
var (
	_ Node = &SelectStmt{}
	_ Node = &FieldList{}
	_ Node = &SelectField{}
	_ Node = &TableName{}
	_ Node = &TableRefsClause{}
	_ Node = &TableRefs{}
	_ Node = &TableRef{}
	_ Node = &GroupByClause{}
	_ Node = &OrderByClause{}
	_ Node = &Limit{}
	_ Node = &HavingClause{}
	_ Node = &ByItem{}
	_ Node = &ByList{}
	_ Node = &ExprList{}

	_ Node = &ValueExpr{}
	_ Node = &BinaryOpExpr{}
	_ Node = &ColumnNameExpr{}
	_ Node = &PatternLikeExpr{}
	_ Node = &PatternInExpr{}
	_ Node = &BetweenExpr{}
	_ Node = &IsTruthExpr{}
	_ Node = &IsNullExpr{}
	_ Node = &UnaryOpExpr{}
)
*/

// Node is interface that should be implemented by all ast nodes.
type Node interface {
	Text() string
}

// node is a struct implements basic Node interface.
type node struct {
}

func (n *node) Text() string {
	return ""
}

// ExprNode is ast expression interface.
type ExprNode interface {
	Node

	parser.Walkable

	// Eval gets value of expression.
	// param1: the real data of row.
	// return: the calculated value of the expression.
	Eval(sqltypes.SQLRow) (sqltypes.Kind, interface{}, error)
	// Check checks if the semantics of the expression is correct.
	// param1: alias of the table to actual table name mapping.
	// param2: the map of table name to metadata of columns.
	// columns is a map from column names to column objects.
	// parma3: the map of alias that used in select fields.
	// return: the kind of column and the kind of elements.
	Check(map[string]*TableNameRef, map[string]sqltypes.Columns, map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error)

	parser.Translator
}

// TableNameRef is the map of alias of the table or
// actual table name to actual table name.
type TableNameRef struct {
	BaseID string
	ID     string
	Name   string
}

// AliasInfo provides the Check() result of an alias field and the original
// alias expression
type AliasInfo struct {
	Kind        sqltypes.Kind
	ElmtKind    sqltypes.Kind
	AliasedExpr ExprNode
}

type AggFuncNode interface {
	ExprNode
	Update(sqltypes.SQLRow) error
}

type ExprList struct {
	node
	List []ExprNode
}

type ExplainStmt struct {
	node
	Select *SelectStmt
}

type SelectStmt struct {
	node
	*SelectOpt
	Distinct bool
	Fields   *FieldList
	From     *TableRefsClause
	Where    ExprNode
	GroupBy  *GroupByClause
	Having   *HavingClause
	OrderBy  *OrderByClause
	Limit    *Limit

	// Hash stores the hex-encoded SHA-1 value of the raw SQL string. It is
	// used for caching the execution plan of the statement.
	Hash string
}

type InsertStmt struct {
	node
	Table   *TableRef
	Insert  *InsertClause
	Replace bool
}

type UpdateStmt struct {
	node
	Table *TableRef
	Set   *SetClause
	Where ExprNode
}

type DeleteStmt struct {
	node
	Table *TableRef
	Where ExprNode
}

type SelectOpt struct {
	node
	Distinct bool
}

type FieldList struct {
	node
	Fields []*SelectField
}

type TableName struct {
	node
	Schema string
	Name   string
}

type ResultSet interface {
	Node
	resultSet()
}

type TableRef struct {
	node
	Name   *TableName
	AsName string
}

func (*TableRef) resultSet() {}

type TableRefs struct {
	node
	List []ResultSet
}

type TableRefsClause struct {
	node
	Refs *TableRefs
}

type JoinTable struct {
	node
	Type  JoinType
	Left  ResultSet
	Right ResultSet
	On    ExprNode
}

func (*JoinTable) resultSet() {}

type GroupByClause struct {
	node
	Items *ByList
}

type OrderByClause struct {
	node
	Items *ByList
}

type Limit struct {
	node
	Offset int64
	Count  int64
	Skip   bool
}

type HavingClause struct {
	node
	Expr ExprNode
}

type ByItem struct {
	node
	Expr      ExprNode
	Desc      bool
	NullOrder bool
}

type ByList struct {
	node
	List []*ByItem
}

type InsertClause struct {
	node
	Columns    []string
	ColumnKeys []string
	Values     []*ValueList
}

type ValueList struct {
	Values []*ValueExpr
}

func (insert *InsertClause) Check(tableCols map[string]*sqltypes.Column, columns []*sqltypes.Column, kv bool) error {
	if insert.Columns == nil {
		for _, col := range columns {
			if !col.CanInsert(false) {
				continue
			}
			insert.Columns = append(insert.Columns, col.Name)
		}
	}
	insert.ColumnKeys = make([]string, len(insert.Columns))

	for i, columnName := range insert.Columns {
		column := tableCols[columnName]
		if column == nil {
			err := fmt.Errorf("no such column %s", columnName)
			return err
		}

		if !column.CanInsert(false) {
			err := fmt.Errorf("column %s doesn't support insert", column.Name)
			return err
		}

		insert.ColumnKeys[i] = column.Key

		for _, list := range insert.Values {
			if len(list.Values) != len(insert.Columns) {
				err := fmt.Errorf("column count doesn't match value count")
				return err
			}

			if kv {
				val, err := basemanager.ConvertValue(column, list.Values[i].V, true)
				if err != nil {
					return fmt.Errorf("failed to convert value: %w", err)
				}
				list.Values[i].V = val
			}

			kind := list.Values[i].K
			if column.Type == "single-select" && kind == sqltypes.KindString {
				continue
			}
			if column.Type == "multiple-select" && kind == sqltypes.KindSlice {
				continue
			}
			if column.Type == "list" && kind == sqltypes.KindSlice {
				continue
			}
			if !checkColumnKindMatch(column.Kind, kind) {
				err := fmt.Errorf("column %s type mismatch", columnName)
				return err
			}
		}
	}
	return nil
}

func checkColumnKindMatch(k1, k2 sqltypes.Kind) bool {
	if k1 == k2 {
		return true
	}
	switch k1 {
	case sqltypes.KindTime:
		if k2 == sqltypes.KindString {
			return true
		}
	case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
		switch k2 {
		case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
			return true
		}
	}

	return k2 == sqltypes.KindNULL
}

type SetClause struct {
	node
	Columns    []string
	ColumnKeys []string
	Values     []ExprNode
}

func (set *SetClause) Check(refs map[string]*TableNameRef, tblCols map[string]sqltypes.Columns, tableCols map[string]*sqltypes.Column) error {
	set.ColumnKeys = make([]string, len(set.Columns))
	for i, columnName := range set.Columns {
		column := tableCols[columnName]
		if column == nil {
			err := fmt.Errorf("no such column %s", columnName)
			return err
		}

		if !column.CanUpdate() {
			err := fmt.Errorf("column %s can't be updated", column.Name)
			return err
		}

		set.ColumnKeys[i] = column.Key

		switch val := set.Values[i].(type) {
		case *ValueExpr:
			converted, err := basemanager.ConvertValue(column, val.V, true)
			if err != nil {
				return fmt.Errorf("failed to convert value: %w", err)
			}
			val.V = converted

			kind := val.K
			if column.Type == "single-select" && kind == sqltypes.KindString {
				continue
			}
			if column.Type == "multiple-select" && kind == sqltypes.KindSlice {
				continue
			}
			if column.Type == "list" && kind == sqltypes.KindSlice {
				continue
			}
			if !checkColumnKindMatch(column.Kind, kind) {
				err := fmt.Errorf("column %s type mismatch", columnName)
				return err
			}
		case *ListFuncExpr:
			kind, elmt, err := val.Check(refs, tblCols, nil)
			if err != nil {
				return err
			}
			if kind == sqltypes.KindSlice {
				if column.Type != "list" || !checkColumnKindMatch(column.ElmtKind, elmt) {
					return fmt.Errorf("column %s type mismatch", columnName)
				}
				continue
			}
			if column.Type == "single-select" && kind == sqltypes.KindString {
				continue
			}
			if !checkColumnKindMatch(column.Kind, kind) {
				return fmt.Errorf("column %s type mismatch", columnName)
			}
		default:
			return fmt.Errorf("invalid set value")
		}
	}

	return nil
}

type ValueExpr struct {
	K       sqltypes.Kind
	V       interface{}
	Paramed bool
}

func (expr *ValueExpr) Text() string {
	return fmt.Sprintf("%v", expr.V)
}

func (expr *ValueExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	switch x := expr.V.(type) {
	case time.Time:
		buf.WriteString("'")
		buf.WriteString(x.Format("2006-01-02 15:04:05"))
		buf.WriteString("'")
	case sqltypes.Time:
		buf.WriteString(",")
		buf.WriteString(x.Format("2006-01-02 15:04:05"))
		buf.WriteString("'")
	case float64:
		fmt.Fprintf(buf, "%v::double", x)
	case string:
		buf.WriteString("'")
		buf.WriteString(strings.ReplaceAll(x, "'", "''"))
		buf.WriteString("'")
	case bool:
		if x {
			buf.WriteString("TRUE")
		} else {
			buf.WriteString("FALSE")
		}
	case nil:
		buf.WriteString("NULL")
	default:
		return sqltypes.KindError, parser.ErrNotSupported
	}
	return expr.K, nil
}

func (expr *ValueExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.K, expr.V, nil
}

func (expr *ValueExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	elmtKind := expr.K
	if expr.K == sqltypes.KindSlice {
		slice, ok := expr.V.(*sqltypes.SQLSlice)
		if ok {
			elmtKind = slice.ElmtKind
		}
	}
	return expr.K, elmtKind, nil
}

func (expr *ValueExpr) Walk(walker parser.Walker) {
	walker(expr)
}

type SelectField struct {
	node
	WildCard *WildCardField
	Expr     ExprNode
	AsName   string
}

type SelectFieldList struct {
	node
	List []*SelectField
}

type WildCardField struct {
	BaseID string
	Table  string
}

type BinaryOpExpr struct {
	Op OpCode
	L  ExprNode
	R  ExprNode
}

func (expr *BinaryOpExpr) text() string {
	var op string
	switch expr.Op {
	case Mul:
		op = "*"
	case Div:
		op = "/"
	case Mod:
		op = "%"
	case Plus:
		op = "+"
	case Minus:
		op = "-"
	case LeftShift:
		op = "<<"
	case RightShift:
		op = ">>"
	case And:
		op = "&"
	case Or:
		op = "|"
	case GE:
		op = ">="
	case GT:
		op = ">"
	case LE:
		op = "<="
	case LT:
		op = "<"
	case NE:
		op = "!="
	case EQ:
		op = "="
	}

	return op
}

func (expr *BinaryOpExpr) Text() string {
	op := expr.text()
	text := fmt.Sprintf("%v %s %v", expr.L.Text(), op, expr.R.Text())
	return text
}

func (expr *BinaryOpExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kindL, err := expr.L.Translate(info, buf)
	if err != nil {
		return kindL, err
	}
	buf.WriteString(" ")
	buf.WriteString(expr.text())
	buf.WriteString(" ")
	kindR, err := expr.R.Translate(info, buf)
	if err != nil {
		return kindR, err
	}
	buf.WriteString(")")

	switch expr.Op {
	case GE, GT, LE, LT, NE, EQ:
		return sqltypes.KindBool, nil
	default:
		return kindL, nil
	}
}

func (expr *BinaryOpExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	lk, lv, _ := expr.L.Eval(row)

	rk, rv, _ := expr.R.Eval(row)

	return expr.binaryOp(lk, rk, lv, rv)
}

func (expr *BinaryOpExpr) binaryOp(lk, rk sqltypes.Kind, lv, rv interface{}) (sqltypes.Kind, interface{}, error) {
	switch expr.Op {
	case Mul:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			return sqltypes.KindFloat64, f1 * f2, nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			return sqltypes.KindFloat32, f1 * f2, nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 * n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case Div:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			if f2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindFloat64, f1 / f2, nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			if f2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindFloat32, f1 / f2, nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			if n2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindInt, n1 / n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case Mod:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			if f2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindFloat64, math.Mod(f1, f2), nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			if f2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindFloat32, float32(math.Mod(float64(f1), float64(f2))), nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			if n2 == 0 {
				return sqltypes.KindNULL, nil, nil
			}
			return sqltypes.KindInt, n1 % n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case Plus:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			return sqltypes.KindFloat64, f1 + f2, nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			return sqltypes.KindFloat32, f1 + f2, nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 + n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case Minus:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			return sqltypes.KindFloat64, f1 - f2, nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			return sqltypes.KindFloat32, f1 - f2, nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 - n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case LeftShift:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			value := int64(f1) << int64(f2)
			return sqltypes.KindFloat64, float64(value), nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			value := int64(f1) << int64(f2)
			return sqltypes.KindFloat32, float32(value), nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 << n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case RightShift:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			value := int64(f1) >> int64(f2)
			return sqltypes.KindFloat64, float64(value), nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			value := int64(f1) >> int64(f2)
			return sqltypes.KindFloat32, float32(value), nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 >> n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case And:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			value := int64(f1) & int64(f2)
			return sqltypes.KindFloat64, float64(value), nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			value := int64(f1) & int64(f2)
			return sqltypes.KindFloat32, float32(value), nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 & n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case Or:
		kind, v1, v2, ok := isNumValuesMatch(lv, rv)
		if !ok {
			return sqltypes.KindNULL, nil, nil
		}
		switch kind {
		case sqltypes.KindFloat64:
			f1, _ := v1.(float64)
			f2, _ := v2.(float64)
			value := int64(f1) | int64(f2)
			return sqltypes.KindFloat64, float64(value), nil
		case sqltypes.KindFloat32:
			f1, _ := v1.(float32)
			f2, _ := v2.(float32)
			value := int64(f1) | int64(f2)
			return sqltypes.KindFloat32, float32(value), nil
		case sqltypes.KindInt:
			n1, _ := v1.(int64)
			n2, _ := v2.(int64)
			return sqltypes.KindInt, n1 | n2, nil
		default:
			return sqltypes.KindNULL, nil, nil
		}
	case GE:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, false, nil
		}
		if sqltypes.CompareAscNF(lv, rv) >= 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case GT:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, false, nil
		}
		if sqltypes.CompareAscNF(lv, rv) > 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case LE:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, false, nil
		}
		if sqltypes.CompareAscNF(lv, rv) <= 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case LT:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, false, nil
		}
		if sqltypes.CompareAscNF(lv, rv) < 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case NE:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, true, nil
		}
		if sqltypes.CompareAscNF(lv, rv) != 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	case EQ:
		lv, rv, ok := isKindsMatch(lk, rk, lv, rv)
		if !ok {
			return sqltypes.KindBool, false, nil
		}
		if sqltypes.CompareAscNF(lv, rv) == 0 {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	return sqltypes.KindNULL, nil, nil
}

func isNumValuesMatch(lv, rv interface{}) (sqltypes.Kind, any, any, bool) {
	if _, ok := lv.(*sqltypes.SQLSlice); ok {
		return sqltypes.KindNULL, nil, nil, false
	}
	if _, ok := rv.(*sqltypes.SQLSlice); ok {
		return sqltypes.KindNULL, nil, nil, false
	}

	switch v1 := lv.(type) {
	case float64:
		switch v2 := rv.(type) {
		case float64:
			return sqltypes.KindFloat64, v1, v2, true
		case float32:
			return sqltypes.KindFloat64, v1, float64(v2), true
		case int64:
			return sqltypes.KindFloat64, v1, float64(v2), true
		}
	case float32:
		switch v2 := rv.(type) {
		case float64:
			return sqltypes.KindFloat64, float64(v1), v2, true
		case float32:
			return sqltypes.KindFloat32, v1, v2, true
		case int64:
			return sqltypes.KindFloat32, v1, float32(v2), true
		}
	case int64:
		switch v2 := rv.(type) {
		case float64:
			return sqltypes.KindFloat64, float64(v1), v2, true
		case float32:
			return sqltypes.KindFloat32, float32(v1), v2, true
		case int64:
			return sqltypes.KindInt, v1, v2, true
		}
	}

	return sqltypes.KindNULL, nil, nil, false
}

func isKindsMatch(lk, rk sqltypes.Kind, lv, rv interface{}) (interface{}, interface{}, bool) {
	if lv == nil || rv == nil {
		return lv, rv, false
	}

	if lk != rk {
		switch lk {
		case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
			switch rk {
			case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
				f1, _ := sqltypes.ToFloat64(lv)
				f2, _ := sqltypes.ToFloat64(rv)
				return f1, f2, true
			}
		}
		return lv, rv, false
	} else if lk == sqltypes.KindSlice {
		l, ok := lv.(*sqltypes.SQLSlice)
		if !ok {
			return lv, rv, false
		}
		r, ok := rv.(*sqltypes.SQLSlice)
		if !ok {
			return lv, rv, false
		}
		if l.ElmtKind != r.ElmtKind {
			return lv, rv, false
		}

		return lv, rv, true
	}

	// the value may be generated by formula,
	// so the time may be sqltypes.Time, we convert it to normal time for SQL calculation.
	if lk == sqltypes.KindTime {
		lv, _ = sqltypes.GetRealTime(lv)
	}
	if rk == sqltypes.KindTime {
		rv, _ = sqltypes.GetRealTime(rv)
	}

	return lv, rv, true
}

func (expr *BinaryOpExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	k1, e1, err := expr.L.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	k2, e2, err := expr.R.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if k1 != k2 && !checkKindCompatibility(k1, k2, e1, e2) {
		err = fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if k1 == sqltypes.KindString && (k2 == sqltypes.KindTime || e2 == sqltypes.KindTime) {
		vL, ok := expr.L.(*ValueExpr)
		if !ok {
			err = fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		v, _ := vL.V.(string)
		t, err := utils.ParseTime(v)
		if err != nil {
			err := fmt.Errorf("failed to parse time string %v: %v", v, err)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.L = &ValueExpr{K: sqltypes.KindTime, V: t}
	} else if k2 == sqltypes.KindString && (k1 == sqltypes.KindTime || e1 == sqltypes.KindTime) {
		vR, ok := expr.R.(*ValueExpr)
		if !ok {
			err = fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		v, _ := vR.V.(string)
		t, err := utils.ParseTime(v)
		if err != nil {
			err := fmt.Errorf("failed to parse time string %v: %v", v, err)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.R = &ValueExpr{K: sqltypes.KindTime, V: t}
	} else if k1 == sqltypes.KindSlice && k2 == sqltypes.KindSlice {
		if expr.Op == Mul || expr.Op == Div || expr.Op == Mod || expr.Op == Plus ||
			expr.Op == Minus || expr.Op == LeftShift || expr.Op == RightShift ||
			expr.Op == And || expr.Op == Or {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if e1 == sqltypes.KindString && e2 == sqltypes.KindTime {
			vL, ok := expr.L.(*ValueExpr)
			if !ok {
				err = fmt.Errorf("type mismatch: %v", expr.Text())
				return sqltypes.KindError, sqltypes.KindError, err
			}
			slice, _ := vL.V.(*sqltypes.SQLSlice)
			elements := []any{}
			for _, e := range slice.Elements {
				v, _ := e.(string)
				t, err := utils.ParseTime(v)
				if err != nil {
					err := fmt.Errorf("failed to parse time string %v: %v", v, err)
					return sqltypes.KindError, sqltypes.KindError, err
				}
				elements = append(elements, t)
			}
			slice.ElmtKind = sqltypes.KindTime
			slice.Elements = elements
		} else if e1 == sqltypes.KindTime && e2 == sqltypes.KindString {
			vR, ok := expr.R.(*ValueExpr)
			if !ok {
				err = fmt.Errorf("type mismatch: %v", expr.Text())
				return sqltypes.KindError, sqltypes.KindError, err
			}
			slice, _ := vR.V.(*sqltypes.SQLSlice)
			elements := []any{}
			for _, e := range slice.Elements {
				v, _ := e.(string)
				t, err := utils.ParseTime(v)
				if err != nil {
					err := fmt.Errorf("failed to parse time string %v: %v", v, err)
					return sqltypes.KindError, sqltypes.KindError, err
				}
				elements = append(elements, t)
			}
			slice.ElmtKind = sqltypes.KindTime
			slice.Elements = elements
		}
	}

	// column type is single select or multiple select.
	// need to convert option's name to id.
	err = expr.handleSelect(tableCols)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if expr.Op == GE || expr.Op == GT ||
		expr.Op == LE || expr.Op == LT ||
		expr.Op == NE || expr.Op == EQ {
		return sqltypes.KindBool, sqltypes.KindBool, nil
	}

	if e1 != sqltypes.KindFloat64 && e1 != sqltypes.KindFloat32 && e1 != sqltypes.KindInt {
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	return e1, e1, nil
}

func checkKindCompatibility(k1, k2, e1, e2 sqltypes.Kind) bool {
	if k1 == sqltypes.KindTime && k2 == sqltypes.KindString || k1 == sqltypes.KindString && k2 == sqltypes.KindTime {
		return true
	}
	if e1 == sqltypes.KindTime && k2 == sqltypes.KindString || k1 == sqltypes.KindString && e2 == sqltypes.KindTime {
		return true
	}

	switch e1 {
	case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
		switch e2 {
		case sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindInt:
			return true
		}
	}

	return false
}

func (expr *BinaryOpExpr) handleSelect(tableCols map[string]sqltypes.Columns) error {
	l, ok := expr.L.(*ColumnNameExpr)
	// l.Table is empty when the ColumnNameExpr is an alias and the aliased
	// expression is not a column. So it does not need to translate names.
	if ok && l.Table != "" {
		r, ok := expr.R.(*ValueExpr)
		if !ok || r.K != sqltypes.KindString {
			return nil
		}
		id, err := nameToID(r, l, tableCols)
		if err != nil {
			if !errors.Is(err, sqltypes.ErrOptionNotExists) {
				return err
			}
		}

		expr.R = &ValueExpr{K: sqltypes.KindString, V: id}

		return nil
	}

	r, ok := expr.R.(*ColumnNameExpr)
	// r.Table is empty when the ColumnNameExpr is an alias and the aliased
	// expression is not a column. So it does not need to translate names.
	if ok && r.Table != "" {
		l, ok := expr.L.(*ValueExpr)
		if !ok || l.K != sqltypes.KindString {
			return nil
		}

		id, err := nameToID(l, r, tableCols)
		if err != nil {
			if !errors.Is(err, sqltypes.ErrOptionNotExists) {
				return err
			}
		}

		expr.L = &ValueExpr{K: sqltypes.KindString, V: id}

		return nil
	}

	return nil
}

func nameToID(value *ValueExpr, column *ColumnNameExpr, tableCols map[string]sqltypes.Columns) (string, error) {
	name, _ := value.V.(string)
	columns := tableCols[column.BaseID+"."+column.Table]
	if columns == nil {
		err := fmt.Errorf("no such table: %s", column.Table)
		return "", err
	}

	columnValue, ok := columns[column.Name]
	if !ok {
		err := fmt.Errorf("no such column: %s", column.Name)
		return "", err
	}

	id, err := columnValue.OptionNameToID(name)
	if err != nil {
		return "", err
	}
	return id, nil
}

func (expr *BinaryOpExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.L != nil {
		expr.L.Walk(walker)
	}
	if expr.R != nil {
		expr.R.Walk(walker)
	}
}

type BoolExprType int

const (
	AndExprType BoolExprType = iota
	OrExprType  BoolExprType = iota
	NotExprType BoolExprType = iota
)

type BoolExpr struct {
	BoolOp BoolExprType
	Args   []ExprNode
}

func (expr *BoolExpr) text(strs []string) string {
	if expr.BoolOp == AndExprType {
		return "(" + strings.Join(strs, " AND ") + ")"
	} else if expr.BoolOp == OrExprType {
		return "(" + strings.Join(strs, " OR ") + ")"
	} else if expr.BoolOp == NotExprType {
		return "(NOT " + strings.Join(strs, " ") + ")"
	}
	return ""
}

func (expr *BoolExpr) Text() string {
	var strs []string
	for _, arg := range expr.Args {
		strs = append(strs, arg.Text())
	}
	return expr.text(strs)
}

func (expr *BoolExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	if expr.BoolOp == NotExprType {
		buf.WriteString("NOT ")
	}
	for i, arg := range expr.Args {
		if i > 0 {
			if expr.BoolOp == AndExprType {
				buf.WriteString(" AND ")
			} else if expr.BoolOp == OrExprType {
				buf.WriteString(" OR ")
			}
		}
		kind, err := arg.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *BoolExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	if expr.BoolOp == NotExprType {
		kind, val, _ := expr.Args[0].Eval(row)
		if kind == sqltypes.KindBool {
			b, _ := val.(bool)
			return sqltypes.KindBool, !b, nil
		}
		if kind == sqltypes.KindFloat64 {
			f, _ := val.(float64)
			return sqltypes.KindBool, f == 0, nil
		}
		return sqltypes.KindBool, true, nil
	}

	for _, arg := range expr.Args {
		_, val, _ := arg.Eval(row)

		v, _ := val.(bool)
		if expr.BoolOp == AndExprType && !v {
			return sqltypes.KindBool, false, nil
		} else if expr.BoolOp == OrExprType && v {
			return sqltypes.KindBool, true, nil
		}
	}

	if expr.BoolOp == AndExprType {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *BoolExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	if expr.BoolOp == NotExprType {
		if len(expr.Args) != 1 {
			return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("invalid parameter number for NOT expression: %v", expr.Text())
		}
		k, _, err := expr.Args[0].Check(refs, tableCols, alias)
		if err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if k != sqltypes.KindBool && k != sqltypes.KindFloat64 {
			return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("invalid type for NOT expression: %v", expr.Text())
		}
		return sqltypes.KindBool, sqltypes.KindBool, nil
	}

	for _, arg := range expr.Args {
		if t, _, err := arg.Check(refs, tableCols, alias); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		} else if t != sqltypes.KindBool {
			err := fmt.Errorf("logic operations don't support non-bool types: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	}
	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *BoolExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	for _, arg := range expr.Args {
		if arg != nil {
			arg.Walk(walker)
		}
	}
}

type ColumnNameExpr struct {
	Name        string
	Key         string
	Table       string
	TableID     string
	BaseID      string
	FormulaType string
	Type        string
	Kind        sqltypes.Kind
	// IsAlias is true when the expression is an alias.
	// If the aliased expression is a column, Name, Key, Table and Kind will be
	// set to that column.
	// Otherwise Name and Key contains the expression being aliased. Kind will
	// also be set the kind of the expression result.
	IsAlias bool
	// The JoinIndex represents the index of the table containing the current column, specifically intended for use in Join operations.
	// It will be set at the time of Walk.
	JoinIndex int
}

func (expr *ColumnNameExpr) Text() string {
	if expr.Table != "" {
		return expr.Table + "." + expr.Name
	}

	return expr.Name
}

func (expr *ColumnNameExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if expr.Type == "formula" {
		tableID := info.TableNameToIDs[expr.Table]
		ref, ok := info.Formulas[tableID+"."+expr.Key]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to find the formula expression of column %s in table %s", expr.Key, tableID)
		}
		if ifExpr, ok := ref.(*parser.IfExpr); ok {
			ifExpr.Kind = expr.Kind
		}
		if ifsExpr, ok := ref.(*parser.IfsExpr); ok {
			ifsExpr.Kind = expr.Kind
		}
		return ref.Translate(info.SwitchLanguage(), buf)
	} else if expr.Type == "link-formula" {
		tableID := info.TableNameToIDs[expr.Table]
		columns := info.TableCols[tableID]
		if columns == nil {
			return sqltypes.KindError, fmt.Errorf("failed to find columns for table %s in base %s", tableID, expr.BaseID)
		}
		column, ok := columns[expr.Key]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to get column %s in table %s", expr.Key, tableID)

		}
		data, _ := column.Data.(map[string]interface{})
		linkColumnKey, ok := data["link_column_key"].(string)
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to get link column %s in table %s", expr.Key, tableID)
		}
		linkColumn, ok := columns[linkColumnKey]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to get link column %s in table %s", linkColumnKey, tableID)

		}
		_, _, linkID := linkColumn.GetLinkInfo(tableID)
		tempTable := expr.TableID + "_" + linkID
		fmt.Fprintf(buf, "%q.%q", tempTable, expr.Key)
		return expr.Kind, nil
	} else if expr.Type == "link" {
		tableID := info.TableNameToIDs[expr.Table]
		columns := info.TableCols[tableID]
		if columns == nil {
			return sqltypes.KindError, fmt.Errorf("failed to find columns for table %s in base %s", tableID, expr.BaseID)
		}
		column, ok := columns[expr.Key]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to get column %s in table %s", expr.Key, tableID)

		}
		_, _, linkID := column.GetLinkInfo(tableID)
		tempTable := expr.TableID + "_" + linkID
		fmt.Fprintf(buf, "%q.%q", tempTable, expr.Key)
		return expr.Kind, nil
	}

	if expr.TableID != "" {
		fmt.Fprintf(buf, "%q.%q", expr.TableID, expr.Key)
	} else {
		fmt.Fprintf(buf, "%q", expr.Key)
	}
	return expr.Kind, nil
}

func (expr *ColumnNameExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	if jointRow, ok := row.(*sqltypes.JointRow); ok {
		return expr.Kind, jointRow.Gets(expr.JoinIndex, expr.Key), nil
	} else {
		return expr.Kind, row.Get(expr.Key), nil
	}
}

func (expr *ColumnNameExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	if expr.BaseID != "" {
		tblRef, ok := refs[expr.BaseID+"."+expr.Table]
		if !ok {
			err := fmt.Errorf("no such table %s in base %s", expr.Table, expr.BaseID)
			return sqltypes.KindError, sqltypes.KindError, err
		}

		columns := tableCols[tblRef.BaseID+"."+tblRef.Name]
		if columns == nil {
			err := fmt.Errorf("no such table %s in base %s", tblRef.Name, tblRef.BaseID)
			return sqltypes.KindError, sqltypes.KindError, err
		}

		col, ok := columns[expr.Name]
		if !ok {
			err := fmt.Errorf("no such column: %s", expr.Name)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.TableID = tblRef.ID
		expr.Table = tblRef.Name
		expr.Type = col.Type
		expr.Kind = col.Kind
		expr.Key = col.Key
		return col.Kind, col.ElmtKind, nil
	}

	kind, elmKind, err := expr.columnInTable(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	return kind, elmKind, nil
}

func (expr *ColumnNameExpr) columnInTable(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	var (
		found     bool
		table     *TableNameRef
		tableRefs []*TableNameRef
		column    *sqltypes.Column
	)

	// If table is not empty string, first check if table is an alias, if it is then return the table,
	// if it is not an alias, then get all the refs that contain the table.
	if expr.Table != "" {
		ref, ok := refs[expr.Table]
		if ok {
			tableRefs = []*TableNameRef{ref}
		} else {
			for _, ref := range refs {
				if ref.Name == expr.Table {
					tableRefs = append(tableRefs, ref)
				}
			}
		}
		if len(tableRefs) == 0 {
			err := fmt.Errorf("no such table: %s", expr.Table)
			return sqltypes.KindError, sqltypes.KindError, err
		}
	} else {
		for _, ref := range refs {
			tableRefs = append(tableRefs, ref)
		}
	}

	for _, ref := range tableRefs {
		tblName := ref.Name
		cols, ok := tableCols[ref.BaseID+"."+tblName]
		if !ok {
			continue
		}
		col, ok := cols[expr.Name]
		if !ok {
			continue
		}
		if found {
			err := fmt.Errorf("column %s is ambiguous", expr.Name)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		found = true
		table = ref
		column = col
	}

	info, ok := alias[expr.Name]
	if found && ok {
		err := fmt.Errorf("column %s is ambiguous", expr.Name)
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if found {
		expr.Key = column.Key
		expr.Type = column.Type
		expr.Kind = column.Kind
		expr.Table = table.Name
		expr.TableID = table.ID
		expr.BaseID = table.BaseID
		return column.Kind, column.ElmtKind, nil
	}

	if ok {
		expr.IsAlias = true
		cname, ok := info.AliasedExpr.(*ColumnNameExpr)
		if ok {
			expr.Key = cname.Key
			expr.Name = cname.Name
			expr.Type = cname.Type
			expr.Kind = cname.Kind
			expr.Table = cname.Table
			expr.TableID = cname.TableID
			expr.BaseID = cname.BaseID
		} else {
			expr.Key = info.AliasedExpr.Text()
			expr.Kind = info.Kind
		}
		return info.Kind, info.ElmtKind, nil
	}

	err := fmt.Errorf("no such column: %s", expr.Name)
	return sqltypes.KindError, sqltypes.KindError, err
}

func (expr *ColumnNameExpr) Walk(walker parser.Walker) {
	walker(expr)
}

type ParenthesesExpr struct {
	Expr ExprNode
}

func (expr *ParenthesesExpr) Text() string {
	text := fmt.Sprintf("( %v )", expr.Expr.Text())
	return text
}

func (expr *ParenthesesExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return kind, nil
}

func (expr *ParenthesesExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.Expr.Eval(row)
}

func (expr *ParenthesesExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	return expr.Expr.Check(refs, tableCols, alias)
}

func (expr *ParenthesesExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type PatternLikeExpr struct {
	Expr      ExprNode
	Pattern   ExprNode
	Not       bool
	MatchCase bool
	Escape    byte

	compiledPattern *sqltypes.CompiledPattern
	// for simple match, the field store the PlainValue string without wild-card that can be used for compare directly.
	// for complex match, the field store full PlainValue string.
	PlainValue string
	// compare mode: prefix,suffix,inner,full,regex
	CompareMode string
}

func (expr *PatternLikeExpr) text() string {
	var text string
	if expr.MatchCase {
		text = " LIKE "
	} else {
		text = " ILIKE "
	}
	if expr.Not {
		text = " NOT" + text
	}
	return text
}

func (expr *PatternLikeExpr) Text() string {
	text := expr.text()
	return expr.Expr.Text() + text + expr.Pattern.Text()
}

func (expr *PatternLikeExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	if expr.Not {
		buf.WriteString(" NOT")
	}
	if expr.MatchCase {
		buf.WriteString(" LIKE ")
	} else {
		buf.WriteString(" ILIKE ")
	}
	kind, err = expr.Pattern.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	if expr.Escape != '\\' {
		fmt.Fprintf(buf, " ESCAPE '%c'", expr.Escape)
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *PatternLikeExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	_, v1, _ := expr.Expr.Eval(row)

	if v1 == nil {
		if expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	matched := expr.strMatch(v1)

	if matched && !expr.Not || !matched && expr.Not {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *PatternLikeExpr) strMatch(value interface{}) bool {
	if expr.CompareMode == "regex" {
		pattern := expr.Pattern.(*ValueExpr).V.(string)
		if expr.compiledPattern == nil {
			expr.compiledPattern = sqltypes.CompilePattern(pattern, string(expr.Escape), expr.MatchCase)
		}
		var matched bool
		if len(pattern) > 0 {
			matched = expr.compiledPattern.Match(value, expr.MatchCase)
		}
		return matched
	}

	compareValue, _ := value.(string)

	if !expr.MatchCase {
		compareValue = strings.ToLower(compareValue)
	}

	var matched bool
	if len(expr.PlainValue) > 0 {
		switch expr.CompareMode {
		case "inner":
			matched = strings.Contains(compareValue, expr.PlainValue)
		case "prefix":
			matched = strings.HasPrefix(compareValue, expr.PlainValue)
		case "suffix":
			matched = strings.HasSuffix(compareValue, expr.PlainValue)
		case "full":
			matched = compareValue == expr.PlainValue
		}
	}
	return matched
}

func (expr *PatternLikeExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, _, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if kind != sqltypes.KindString {
		err := fmt.Errorf("only support strings for like clause: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	pattern, ok := expr.Pattern.(*ValueExpr)
	if !ok {
		err := fmt.Errorf("only support string pattern for like clause: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if pattern.K != sqltypes.KindString {
		err := fmt.Errorf("only support string pattern for like clause: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	expr.PlainValue, _ = pattern.V.(string)
	expr.CompareMode = "regex"
	if len(expr.PlainValue) > 0 {
		if (expr.PlainValue[0] == '%' || expr.PlainValue[0] == '_') &&
			(expr.PlainValue[len(expr.PlainValue)-1] == '%' || expr.PlainValue[len(expr.PlainValue)-1] == '_') {
			if len(expr.PlainValue) <= 2 {
				expr.CompareMode = "inner"
				expr.PlainValue = ""
			} else {
				p := expr.PlainValue[1 : len(expr.PlainValue)-1]
				if !strings.Contains(p, "%") && !strings.Contains(p, "_") {
					expr.CompareMode = "inner"
					expr.PlainValue = p
				}
			}
		} else if expr.PlainValue[0] == '%' || expr.PlainValue[0] == '_' {
			if len(expr.PlainValue) == 1 {
				expr.CompareMode = "suffix"
				expr.PlainValue = ""
			} else {
				p := expr.PlainValue[1:]
				if !strings.Contains(p, "%") && !strings.Contains(p, "_") {
					expr.CompareMode = "suffix"
					expr.PlainValue = p
				}
			}
		} else if expr.PlainValue[len(expr.PlainValue)-1] == '%' || expr.PlainValue[len(expr.PlainValue)-1] == '_' {
			p := expr.PlainValue[:len(expr.PlainValue)-1]
			if !strings.Contains(p, "%") && !strings.Contains(p, "_") {
				expr.CompareMode = "prefix"
				expr.PlainValue = p
			}
		} else if !strings.Contains(expr.PlainValue, "%") && !strings.Contains(expr.PlainValue, "_") {
			expr.CompareMode = "full"
		}

		if !expr.MatchCase && expr.CompareMode != "regex" {
			expr.PlainValue = strings.ToLower(expr.PlainValue)
		}
	}
	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *PatternLikeExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
	if expr.Pattern != nil {
		expr.Pattern.Walk(walker)
	}
}

type PatternInExpr struct {
	Expr       ExprNode
	Not        bool
	List       *ExprList
	ListColumn ExprNode

	valuesCache map[string]struct{} // temp map avoid duplicate linear scans when there are many const string values like many _ids
	linearScan  bool
}

func (expr *PatternInExpr) Text() string {
	text := fmt.Sprintf("%v IN EXPRESSION LIST", expr.Expr.Text())
	return text
}

func (expr *PatternInExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" IN (")
	if expr.List != nil {
		for i, e := range expr.List.List {
			if i > 0 {
				buf.WriteString(", ")
			}
			kind, err := e.Translate(info, buf)
			if err != nil {
				return kind, err
			}
		}
	} else {
		kind, err := expr.ListColumn.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	}
	buf.WriteString("))")
	return sqltypes.KindBool, nil
}

func (expr *PatternInExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	kind, v, _ := expr.Expr.Eval(row)
	if v == nil {
		if expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	var sqlSlice *sqltypes.SQLSlice
	if kind == sqltypes.KindSlice {
		sqlSlice, _ = v.(*sqltypes.SQLSlice)
	}
	// avoid duplicate linear scans when there are many const string values like many _ids
	if sqlSlice == nil && kind == sqltypes.KindString && !expr.linearScan {
		val, _ := v.(string)
		if _, ok := expr.valuesCache[val]; ok {
			if !expr.Not {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		} else {
			if !expr.Not {
				return sqltypes.KindBool, false, nil
			}
			return sqltypes.KindBool, true, nil
		}
	}

	if expr.List != nil {
		list := expr.List.List
		for _, e := range list {
			_, v1, _ := e.Eval(row)
			if kind == sqltypes.KindSlice {
				if sqlSlice == nil && v1 == nil {
					if !expr.Not {
						return sqltypes.KindBool, true, nil
					}
					return sqltypes.KindBool, false, nil
				}

				if sqlSlice == nil {
					if !expr.Not {
						return sqltypes.KindBool, false, nil
					}
					return sqltypes.KindBool, true, nil
				}
				ret, _ := sqlSlice.Has(v1)
				if ret && !expr.Not {
					return sqltypes.KindBool, true, nil
				} else if ret && expr.Not {
					return sqltypes.KindBool, false, nil
				}
			} else if sqltypes.CompareAscNF(v, v1) == 0 {
				if !expr.Not {
					return sqltypes.KindBool, true, nil
				}
				return sqltypes.KindBool, false, nil
			}
		}
	} else {
		_, v1, _ := expr.ListColumn.Eval(row)
		slice, _ := v1.(*sqltypes.SQLSlice)
		if v1 == nil || slice == nil {
			if expr.Not {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
		ret, _ := slice.Has(v)
		if ret && !expr.Not {
			return sqltypes.KindBool, true, nil
		} else if ret && expr.Not {
			return sqltypes.KindBool, false, nil
		}
	}

	if !expr.Not {
		return sqltypes.KindBool, false, nil
	}

	return sqltypes.KindBool, true, nil
}

func (expr *PatternInExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	expr.valuesCache = make(map[string]struct{})
	expr.linearScan = false

	if expr.List != nil {
		k, e, err := expr.checkList(refs, tableCols, alias, expr.List, elmKind)
		if err != nil {
			return k, e, err
		}
	} else {
		k, e, err := expr.ListColumn.Check(refs, tableCols, alias)
		if err != nil {
			return k, e, err
		}
		column, ok := expr.ListColumn.(*ColumnNameExpr)
		if !ok {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if kind == sqltypes.KindSlice || column.Type != "list" {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if e != elmKind {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	}

	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *PatternInExpr) checkList(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo,
	list *ExprList, elmtKind sqltypes.Kind) (sqltypes.Kind, sqltypes.Kind, error) {
	kind := sqltypes.KindDefault
	for _, e := range list.List {
		k, _, err := e.Check(refs, tableCols, alias)
		if err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if kind == sqltypes.KindDefault {
			kind = k
		}
		if kind != k {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	}

	switch elmtKind {
	case sqltypes.KindTime:
		for _, e := range list.List {
			k2, _, err := e.Check(refs, tableCols, alias)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}
			if k2 != sqltypes.KindString {
				return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("%s is not a string", expr.Text())
			}
			value, ok := e.(*ValueExpr)
			if !ok {
				continue
			}
			valueStr, ok := value.V.(string)
			if !ok {
				continue
			}
			valueTime, err := utils.ParseTime(valueStr)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}
			value.V = valueTime
			value.K = sqltypes.KindTime
		}

	default:
		for _, e := range list.List {
			k2, _, err := e.Check(refs, tableCols, alias)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}

			if k2 == sqltypes.KindString {
				value, ok := e.(*ValueExpr)
				if !ok {
					expr.linearScan = true
					continue
				}
				column, ok := expr.Expr.(*ColumnNameExpr)
				// column.Table is empty when the ColumnNameExpr is an alias and
				// the aliased expression is not a column. So it does not need to
				// translate names.
				if !ok || column.Table == "" {
					if val, ok := value.V.(string); ok && !expr.linearScan {
						expr.valuesCache[val] = struct{}{}
					}
					continue
				}
				id, err := nameToID(value, column, tableCols)
				if err != nil {
					if errors.Is(err, sqltypes.ErrOptionNotExists) {
						continue
					}
					return sqltypes.KindError, sqltypes.KindError, err
				}
				if !expr.linearScan {
					expr.valuesCache[id] = struct{}{}
				}
				value.V = id
			} else {
				// if there is any expr not const string, we use liner scan
				expr.linearScan = true
			}

			if elmtKind != k2 && !checkColumnKindMatch(elmtKind, k2) {
				err := fmt.Errorf("type mismatch: %v", expr.Text())
				return sqltypes.KindError, sqltypes.KindError, err
			}
		}
	}

	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *PatternInExpr) Walk(walker parser.Walker) {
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
	} else {
		expr.ListColumn.Walk(walker)
	}
}

type BetweenExpr struct {
	Expr ExprNode
	L    ExprNode
	R    ExprNode
	Not  bool
}

func (expr *BetweenExpr) Text() string {
	text := fmt.Sprintf("%v BETWEEN %v AND %v", expr.Expr.Text(), expr.L.Text(), expr.R.Text())
	if expr.Not {
		return "NOT " + text
	}
	return text
}

func (expr *BetweenExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" BETWEEN ")
	kind, err = expr.L.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" AND ")
	kind, err = expr.R.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *BetweenExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	kind, v, _ := expr.Expr.Eval(row)
	_, vL, _ := expr.L.Eval(row)
	_, vR, _ := expr.R.Eval(row)
	return isBetween(kind, v, vL, vR, expr.Not)
}

func isBetween(kind sqltypes.Kind, value, left, right interface{}, Not bool) (sqltypes.Kind, interface{}, error) {
	if value == nil || left == nil || right == nil {
		if Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}
	isMatch := false
	if sqltypes.CompareAscNF(value, left) >= 0 &&
		sqltypes.CompareAscNF(value, right) <= 0 {
		isMatch = true
	}

	if Not {
		return sqltypes.KindBool, !isMatch, nil
	}
	return sqltypes.KindBool, isMatch, nil
}

func (expr *BetweenExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	k, e, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if e != sqltypes.KindFloat64 && e != sqltypes.KindFloat32 && e != sqltypes.KindInt && e != sqltypes.KindString && e != sqltypes.KindTime {
		err := fmt.Errorf("only support number or time for between clause: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	kL, eL, err := expr.L.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	kR, eR, err := expr.R.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if k == sqltypes.KindTime || e == sqltypes.KindTime {
		l, ok := expr.L.(*ValueExpr)
		if !ok {
			err = fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		vL, _ := l.V.(string)
		t1, err := utils.ParseTime(vL)
		if err != nil {
			err := fmt.Errorf("failed to parse time string %v: %v", vL, err)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.L = &ValueExpr{K: sqltypes.KindTime, V: t1}
		r, ok := expr.R.(*ValueExpr)
		if !ok {
			err = fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		vR, _ := r.V.(string)
		t2, err := utils.ParseTime(vR)
		if err != nil {
			err := fmt.Errorf("failed to parse time string %v: %v", vL, err)
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.R = &ValueExpr{K: sqltypes.KindTime, V: t2}
	} else if k == sqltypes.KindSlice {
		if kL != sqltypes.KindSlice || kR != sqltypes.KindSlice {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if e != eL || e != eR {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	} else if e != kL || e != kR {
		if kL != kR {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if !checkColumnKindMatch(e, kL) {
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	}

	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *BetweenExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
	if expr.L != nil {
		expr.L.Walk(walker)
	}
	if expr.R != nil {
		expr.R.Walk(walker)
	}
}

type UnaryOpExpr struct {
	Op OpCode
	V  ExprNode
}

func (expr *UnaryOpExpr) text() string {
	var op string
	switch expr.Op {
	case BitNeg:
		op = "~"
	case Plus:
		op = "+"
	case Minus:
		op = "-"
	}

	return op
}

func (expr *UnaryOpExpr) Text() string {
	op := expr.text()

	text := fmt.Sprintf("%s %v", op, expr.V.Text())
	return text
}

func (expr *UnaryOpExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	switch expr.Op {
	case Plus:
		buf.WriteString("+")
	case Minus:
		buf.WriteString("-")
	default:
		return sqltypes.KindError, parser.ErrNotSupported
	}
	kind, err := expr.V.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return kind, nil
}

func (expr *UnaryOpExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	kind, v, _ := expr.V.Eval(row)
	switch expr.Op {
	case Plus:
		switch kind {
		case sqltypes.KindFloat64:
			return sqltypes.KindFloat64, v, nil
		case sqltypes.KindFloat32:
			return sqltypes.KindFloat32, v, nil
		case sqltypes.KindInt:
			return sqltypes.KindInt, v, nil
		}
	case Minus:
		switch kind {
		case sqltypes.KindFloat64:
			value, _ := v.(float64)
			return sqltypes.KindFloat64, -value, nil
		case sqltypes.KindFloat32:
			value, _ := sqltypes.ToFloat32(v)
			return sqltypes.KindFloat32, -value, nil
		case sqltypes.KindInt:
			value, _ := v.(int64)
			return sqltypes.KindInt, -value, nil
		}
	case BitNeg:
		switch kind {
		case sqltypes.KindFloat64:
			value, _ := v.(float64)
			neg := ^int(value)
			return sqltypes.KindFloat64, float64(neg), nil
		case sqltypes.KindFloat32:
			value, _ := sqltypes.ToFloat32(v)
			neg := ^int(value)
			return sqltypes.KindFloat32, float32(neg), nil
		case sqltypes.KindInt:
			value, _ := v.(int64)
			neg := ^value
			return sqltypes.KindFloat64, neg, nil
		}
	}

	return sqltypes.KindNULL, nil, nil
}

func (expr *UnaryOpExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, _, err := expr.V.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if kind != sqltypes.KindFloat64 {
		err := fmt.Errorf("unary operation don't support non-integer numbers: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	return kind, kind, nil
}

func (expr *UnaryOpExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

type IsTruthExpr struct {
	Expr ExprNode
	Not  bool
	True bool
}

func (expr *IsTruthExpr) text(text string) string {
	if expr.Not {
		text = text + " NOT"
	}
	if expr.True {
		text = text + " TRUE"
	} else {
		text = text + " FALSE"
	}

	return text
}

func (expr *IsTruthExpr) Text() string {
	text := fmt.Sprintf("%v IS", expr.Expr.Text())

	return expr.text(text)
}

func (expr *IsTruthExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" IS ")
	if expr.Not {
		buf.WriteString("NOT ")
	}
	if expr.True {
		buf.WriteString("TRUE")
	} else {
		buf.WriteString("FALSE")
	}
	buf.WriteString(")")
	return sqltypes.KindBool, nil
}

func (expr *IsTruthExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	_, v, _ := expr.Expr.Eval(row)
	var value bool
	switch v1 := v.(type) {
	case bool:
		value = v1
	case nil:
		if expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}
	if !expr.Not {
		if value && expr.True || !value && !expr.True {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}
	if !value && expr.True || value && !expr.True {
		return sqltypes.KindBool, true, nil
	}

	return sqltypes.KindBool, false, nil
}

func (expr *IsTruthExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	_, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if elmKind != sqltypes.KindBool {
		err := fmt.Errorf("%v is not true or false", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *IsTruthExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type IsNullExpr struct {
	Expr ExprNode
	Not  bool
}

func (expr *IsNullExpr) Text() string {
	text := fmt.Sprintf("%v IS", expr.Expr.Text())

	if expr.Not {
		text = text + " NOT"
	}

	text = text + " NULL"

	return text
}

func (expr *IsNullExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(" IS ")
	if expr.Not {
		buf.WriteString("NOT ")
	}
	buf.WriteString("NULL" + ")")
	return sqltypes.KindBool, nil
}

func (expr *IsNullExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	_, v, _ := expr.Expr.Eval(row)

	// The value will be set to error when a formula return an error.
	if _, ok := v.(error); ok {
		if !expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	// An empty SQLSlice value will be considered as NULL.
	slice, _ := v.(*sqltypes.SQLSlice)

	// Before 3.0 version, IsNullValue does not convert "" values of string type columns to nil.
	// So we have to take "" as NULL value here.
	if v == nil || v == "" {
		if !expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}
	if slice != nil && len(slice.Elements) == 0 {
		if !expr.Not {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	if !expr.Not {
		return sqltypes.KindBool, false, nil
	}

	return sqltypes.KindBool, true, nil
}

func (expr *IsNullExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	_, _, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (expr *IsNullExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type AggMaxFuncExpr struct {
	Expr     ExprNode
	Distinct bool
	Max      interface{}
	kind     sqltypes.Kind
}

func (expr *AggMaxFuncExpr) Text() string {
	column, ok := expr.Expr.(*ColumnNameExpr)
	if !expr.Distinct {
		if ok {
			text := fmt.Sprintf("MAX(%v)", column.Name)
			return text
		}
		text := fmt.Sprintf("MAX(%v)", expr.Expr.Text())
		return text
	}

	if ok {
		text := fmt.Sprintf("MAX(DISTINCT %v)", column.Name)
		return text
	}
	text := fmt.Sprintf("MAX(DISTINCT %v)", expr.Expr.Text())
	return text
}

func (expr *AggMaxFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("MAX(")
	if expr.Distinct {
		buf.WriteString("DISTINCT ")
	}
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return kind, nil
}

func (expr *AggMaxFuncExpr) Update(row sqltypes.SQLRow) error {
	_, v, _ := expr.Expr.Eval(row)
	if v == nil {
		return nil
	}
	if expr.Max == nil || sqltypes.Compare(v, expr.Max) > 0 {
		expr.Max = v
	}
	return nil
}

func (expr *AggMaxFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.kind, row.Get(expr.Text()), nil
}

func (expr *AggMaxFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	switch kind {
	case sqltypes.KindFloat64,
		sqltypes.KindFloat32,
		sqltypes.KindInt,
		sqltypes.KindString,
		sqltypes.KindTime:
		expr.kind = kind
	case sqltypes.KindSlice:
		switch elmKind {
		case sqltypes.KindFloat64,
			sqltypes.KindFloat32,
			sqltypes.KindInt,
			sqltypes.KindString,
			sqltypes.KindTime:
			expr.kind = elmKind
		default:
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	default:
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	return expr.kind, expr.kind, nil
}

func (expr *AggMaxFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type AggMinFuncExpr struct {
	Expr     ExprNode
	Distinct bool
	Min      interface{}
	kind     sqltypes.Kind
}

func (expr *AggMinFuncExpr) Text() string {
	column, ok := expr.Expr.(*ColumnNameExpr)
	if !expr.Distinct {
		if ok {
			text := fmt.Sprintf("MIN(%v)", column.Name)
			return text
		}
		text := fmt.Sprintf("MIN(%v)", expr.Expr.Text())
		return text
	}

	if ok {
		text := fmt.Sprintf("MIN(DISTINCT %v)", column.Name)
		return text
	}
	text := fmt.Sprintf("MIN(DISTINCT %v)", expr.Expr.Text())
	return text
}

func (expr *AggMinFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("MIN(")
	if expr.Distinct {
		buf.WriteString("DISTINCT ")
	}
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return kind, nil
}

func (expr *AggMinFuncExpr) Update(row sqltypes.SQLRow) error {
	_, v, _ := expr.Expr.Eval(row)
	if v == nil {
		return nil
	}
	if expr.Min == nil || sqltypes.Compare(v, expr.Min) < 0 {
		expr.Min = v
	}
	return nil
}

func (expr *AggMinFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.kind, row.Get(expr.Text()), nil
}

func (expr *AggMinFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	switch kind {
	case sqltypes.KindFloat64,
		sqltypes.KindFloat32,
		sqltypes.KindInt,
		sqltypes.KindString,
		sqltypes.KindTime:
		expr.kind = kind
	case sqltypes.KindSlice:
		switch elmKind {
		case sqltypes.KindFloat64,
			sqltypes.KindFloat32,
			sqltypes.KindInt,
			sqltypes.KindString,
			sqltypes.KindTime:
			expr.kind = elmKind
		default:
			err := fmt.Errorf("type mismatch: %v", expr.Text())
			return sqltypes.KindError, sqltypes.KindError, err
		}
	default:
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	return expr.kind, expr.kind, nil
}

func (expr *AggMinFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type AggCountFuncExpr struct {
	List     *ExprList
	Expr     ExprNode
	WildCard bool
	Distinct bool
	Count    *CountInfo
}

type CountInfo struct {
	Count     int
	dedupRows map[string]int
}

func newCountInfo() *CountInfo {
	count := new(CountInfo)
	count.Count = 0
	count.dedupRows = make(map[string]int)

	return count
}

func (expr *AggCountFuncExpr) Text() string {
	if expr.WildCard {
		text := "COUNT(*)"
		return text
	}

	var columnText string

	if expr.Expr != nil {
		column, ok := expr.Expr.(*ColumnNameExpr)
		if ok {
			text := fmt.Sprintf("COUNT(%v)", column.Name)
			return text
		}
		text := fmt.Sprintf("COUNT(%v)", expr.Expr.Text())
		return text
	}

	for i, e := range expr.List.List {
		column, ok := e.(*ColumnNameExpr)
		if i == 0 {
			if ok {
				columnText = column.Name
				continue
			}
			columnText = e.Text()
			continue
		}
		if ok {
			columnText = fmt.Sprintf("%v,%v", columnText, column.Name)
			continue
		}
		columnText = fmt.Sprintf("%v,%v", columnText, e.Text())
	}
	text := fmt.Sprintf("COUNT(DISTINCT %v)", columnText)
	return text
}

func (expr *AggCountFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("COUNT(")
	switch {
	case expr.WildCard:
		buf.WriteString("*")
	case expr.Expr != nil:
		kind, err := expr.Expr.Translate(info, buf)
		if err != nil {
			return kind, err
		}
	case len(expr.List.List) > 0:
		buf.WriteString("DISTINCT ")
		for i, item := range expr.List.List {
			if i > 0 {
				buf.WriteString(", ")
			}
			kind, err := item.Translate(info, buf)
			if err != nil {
				return kind, err
			}
		}
	default:
		return sqltypes.KindError, parser.ErrNotSupported
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *AggCountFuncExpr) Update(row sqltypes.SQLRow) error {
	if expr.Count == nil {
		expr.Count = newCountInfo()
	}
	if expr.WildCard {
		// count(*)
		count := expr.Count
		count.Count++
		return nil
	} else if expr.Expr != nil {
		// count(expression)
		count := expr.Count
		_, v, _ := expr.Expr.Eval(row)
		if v == nil {
			return nil
		}
		count.Count++
		return nil
	}

	// count(DISTINCT expression [, expression])
	count := expr.Count

	list := expr.List.List
	var builder strings.Builder
	var isNotNil bool
	for _, e := range list {
		_, v, _ := e.Eval(row)
		// ignore NULL
		isNotNil = v != nil
		k := fmt.Sprint(v)
		builder.WriteString(k)
	}
	k := builder.String()

	if !isNotNil {
		return nil
	}

	if _, ok := count.dedupRows[k]; ok {
		return nil
	}

	count.Count++
	count.dedupRows[k] = 1

	return nil
}

func (expr *AggCountFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return sqltypes.KindFloat64, row.Get(expr.Text()), nil
}

func (expr *AggCountFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	if expr.WildCard {
		return sqltypes.KindFloat64, sqltypes.KindFloat64, nil
	}
	if expr.Expr != nil {
		_, _, err := expr.Expr.Check(refs, tableCols, alias)
		if err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		return sqltypes.KindFloat64, sqltypes.KindFloat64, nil
	}
	list := expr.List.List
	for _, e := range list {
		_, _, err := e.Check(refs, tableCols, alias)
		if err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
	}

	return sqltypes.KindFloat64, sqltypes.KindFloat64, nil
}

func (expr *AggCountFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.WildCard {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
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

type AggSumFuncExpr struct {
	Expr     ExprNode
	Distinct bool
	Sum      *SumInfo
	kind     sqltypes.Kind
}

type SumInfo struct {
	Sum       float64
	dedupRows map[float64]float64
}

func newSumInfo(v float64) *SumInfo {
	sum := new(SumInfo)
	sum.dedupRows = make(map[float64]float64)
	sum.Sum = v

	return sum
}

func (expr *AggSumFuncExpr) Name() string {
	return "sum"
}

func (expr *AggSumFuncExpr) Text() string {
	column, ok := expr.Expr.(*ColumnNameExpr)
	if !expr.Distinct {
		if ok {
			text := fmt.Sprintf("SUM(%v)", column.Name)
			return text
		}
		text := fmt.Sprintf("SUM(%v)", expr.Expr.Text())
		return text
	}

	if ok {
		text := fmt.Sprintf("SUM(DISTINCT %v)", column.Name)
		return text
	}
	text := fmt.Sprintf("SUM(DISTINCT %v)", expr.Expr.Text())
	return text
}

func (expr *AggSumFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("SUM(")
	if expr.Distinct {
		buf.WriteString("DISTINCT ")
	}
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *AggSumFuncExpr) Update(row sqltypes.SQLRow) error {
	_, v, _ := expr.Expr.Eval(row)

	if expr.Sum == nil {
		expr.Sum = newSumInfo(0)
	}

	if v == nil {
		return nil
	}

	f, _ := sqltypes.ToFloat64(v)

	if !expr.Distinct {
		sum := expr.Sum
		sum.Sum = sum.Sum + f
		return nil
	}

	sum := expr.Sum

	if _, ok := sum.dedupRows[f]; ok {
		return nil
	}

	sum.Sum = sum.Sum + f
	sum.dedupRows[f] = f
	return nil
}

func (expr *AggSumFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.kind, row.Get(expr.Text()), nil
}

func (expr *AggSumFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if kind != sqltypes.KindFloat64 && kind != sqltypes.KindFloat32 && kind != sqltypes.KindInt {
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	expr.kind = sqltypes.KindFloat64
	return kind, elmKind, nil
}

func (expr *AggSumFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type AggAvgFuncExpr struct {
	Expr     ExprNode
	Distinct bool
	Avg      *AvgInfo
	kind     sqltypes.Kind
}

type AvgInfo struct {
	Sum       float64
	Num       float64
	dedupRows map[float64]float64
}

func newAvgInfo() *AvgInfo {
	avg := new(AvgInfo)
	avg.dedupRows = make(map[float64]float64)

	return avg
}

func (expr *AggAvgFuncExpr) Name() string {
	return "avg"
}

func (expr *AggAvgFuncExpr) Text() string {
	column, ok := expr.Expr.(*ColumnNameExpr)
	if !expr.Distinct {
		if ok {
			text := fmt.Sprintf("AVG(%v)", column.Name)
			return text
		}
		text := fmt.Sprintf("AVG(%v)", expr.Expr.Text())
		return text
	}

	if ok {
		text := fmt.Sprintf("AVG(DISTINCT %v)", column.Name)
		return text
	}
	text := fmt.Sprintf("AVG(DISTINCT %v)", expr.Expr.Text())
	return text
}

func (expr *AggAvgFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("AVG(")
	if expr.Distinct {
		buf.WriteString("DISTINCT ")
	}
	kind, err := expr.Expr.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return sqltypes.KindFloat64, nil
}

func (expr *AggAvgFuncExpr) Update(row sqltypes.SQLRow) error {
	if expr.Avg == nil {
		expr.Avg = newAvgInfo()
	}
	_, v, _ := expr.Expr.Eval(row)

	f, ok := sqltypes.ToFloat64(v)
	if !ok {
		return nil
	}

	if !expr.Distinct {
		avg := expr.Avg

		avg.Sum = avg.Sum + f
		avg.Num++
		return nil
	}

	avg := expr.Avg

	if _, ok := avg.dedupRows[f]; ok {
		return nil
	}

	avg.Sum = avg.Sum + f
	avg.Num++
	avg.dedupRows[f] = f
	return nil
}

func (expr *AggAvgFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return expr.kind, row.Get(expr.Text()), nil
}

func (expr *AggAvgFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if kind != sqltypes.KindFloat64 && kind != sqltypes.KindFloat32 && kind != sqltypes.KindInt {
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}
	expr.kind = sqltypes.KindFloat64
	return kind, elmKind, nil
}

func (expr *AggAvgFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	if expr.Expr != nil {
		expr.Expr.Walk(walker)
	}
}

type AggListFuncExpr struct {
	Expr   ExprNode
	Values []sqltypes.LinkedRow
}

func (expr *AggListFuncExpr) Text() string {
	return "LIST_AGG(" + expr.Expr.Text() + ")"
}

func (expr *AggListFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, parser.ErrNotSupported
}

func (expr *AggListFuncExpr) Check(refs map[string]*TableNameRef, columns map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	if _, ok := expr.Expr.(*ColumnNameExpr); !ok {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("LIST_AGG requires a column")
	}

	kind, _, err := expr.Expr.Check(refs, columns, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err

	}

	return sqltypes.KindSlice, kind, err
}

func (expr *AggListFuncExpr) Update(row sqltypes.SQLRow) error {
	column := expr.Expr.(*ColumnNameExpr)
	pk := row.Gets(column.JoinIndex, "_pk")
	if sqltypes.IsNull(pk) {
		return nil
	}

	_, value, err := column.Eval(row)
	if err != nil {
		return err
	}

	key, _ := sqltypes.ToInt64(pk)
	expr.Values = append(expr.Values, sqltypes.LinkedRow{PrimaryKey: key, DisplayValue: value})

	return nil
}

func (expr *AggListFuncExpr) Result() *sqltypes.SQLSlice {
	slices.SortStableFunc(expr.Values, func(a, b sqltypes.LinkedRow) int {
		return cmp.Compare(a.PrimaryKey, b.PrimaryKey)
	})

	displayKind := expr.Expr.(*ColumnNameExpr).Kind
	result := sqltypes.NewSQLSlice(displayKind)
	result.DisplayValKind = displayKind
	for _, value := range expr.Values {
		result.Elements = append(result.Elements, &value)
	}
	return result
}

func (expr *AggListFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	return sqltypes.KindSlice, row.Get(expr.Text()), nil
}

func (expr *AggListFuncExpr) Walk(walker parser.Walker) {
	if walker(expr) {
		expr.Expr.Walk(walker)
	}
}

type ExtendedSliceExpr struct {
	Expr      ExprNode
	List      *ExprList
	Condition string
}

func (expr *ExtendedSliceExpr) text(slice string, list []string) string {
	var text string

	switch expr.Condition {
	case "hasAnyOf":
		text = fmt.Sprintf(`HASANYOF("%s",%s)`, slice, strings.Join(list, ","))
	case "hasAllOf":
		text = fmt.Sprintf(`HASALLOF("%s",%s)`, slice, strings.Join(list, ","))
	case "hasNoneOf":
		text = fmt.Sprintf(`HASNONEOF("%s",%s)`, slice, strings.Join(list, ","))
	case "isExactly":
		text = fmt.Sprintf(`ISEXACTLY("%s",%s)`, slice, strings.Join(list, ","))
	}

	return text
}

func (expr *ExtendedSliceExpr) Text() string {
	slice := expr.Expr.Text()
	list := make([]string, 0)
	for _, l := range expr.List.List {
		list = append(list, l.Text())
	}
	text := expr.text(slice, list)

	return text
}

func (expr *ExtendedSliceExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, parser.ErrNotSupported
}

func (expr *ExtendedSliceExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	_, v, _ := expr.Expr.Eval(row)
	list := expr.List.List

	sqlSlice, ok := v.(*sqltypes.SQLSlice)
	if !ok {
		if expr.Condition == "hasNoneOf" {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}

	switch expr.Condition {
	case "hasAnyOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row)
			ret, _ := sqlSlice.Has(v1)
			if ret {
				return sqltypes.KindBool, true, nil
			}
		}
		return sqltypes.KindBool, false, nil
	case "hasAllOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row)
			ret, _ := sqlSlice.Has(v1)
			if !ret {
				return sqltypes.KindBool, false, nil
			}
		}
		return sqltypes.KindBool, true, nil
	case "hasNoneOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row)

			ret, _ := sqlSlice.Has(v1)
			if ret {
				return sqltypes.KindBool, false, nil
			}
		}
		return sqltypes.KindBool, true, nil
	case "isExactly":
		if len(list) != len(sqlSlice.Elements) {
			return sqltypes.KindBool, false, nil
		}

		if len(sqlSlice.Elements) == 0 {
			return sqltypes.KindBool, true, nil
		}

		if _, ok := sqlSlice.Elements[0].(*sqltypes.LinkedRow); ok {
			// Restore slice of LinkedRow order by _pk.
			defer func() {
				sort.Slice(sqlSlice.Elements, func(i, j int) bool {
					return sqlSlice.Elements[i].(*sqltypes.LinkedRow).PrimaryKey < sqlSlice.Elements[j].(*sqltypes.LinkedRow).PrimaryKey
				})
			}()
		}

		err := sortSlice(sqlSlice)
		if err != nil {
			return sqltypes.KindBool, false, nil
		}

		for i, e := range list {
			_, v1, err := e.Eval(row)
			if err != nil {
				return sqltypes.KindBool, false, err
			}
			v2 := sqlSlice.Elements[i]
			if r, ok := v2.(*sqltypes.LinkedRow); ok {
				v2 = r.DisplayValue
			}

			if sqltypes.CompareAscNF(v1, v2) != 0 {
				return sqltypes.KindBool, false, nil
			}
		}
		return sqltypes.KindBool, true, nil
	}

	return sqltypes.KindBool, false, nil
}

func sortSlice(sqlSlice *sqltypes.SQLSlice) error {
	switch sqlSlice.ElmtKind {
	case sqltypes.KindString, sqltypes.KindFloat64, sqltypes.KindFloat32,
		sqltypes.KindInt, sqltypes.KindBool, sqltypes.KindTime:
		sort.Slice(sqlSlice.Elements, func(i, j int) bool {
			left, right := sqlSlice.Elements[i], sqlSlice.Elements[j]
			if linked, ok := left.(*sqltypes.LinkedRow); ok {
				left = linked.DisplayValue
			}
			if linked, ok := right.(*sqltypes.LinkedRow); ok {
				right = linked.DisplayValue
			}
			return sqltypes.CompareAscNF(left, right) < 0
		})
		return nil
	case sqltypes.KindOther:
		return nil
	}

	return fmt.Errorf("failed to sort sql slice")
}

func (expr *ExtendedSliceExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmKind, err := expr.Expr.Check(refs, tableCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	if kind != sqltypes.KindSlice {
		err := fmt.Errorf("type mismatch: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	var elmKind2 sqltypes.Kind
	switch elmKind {
	case sqltypes.KindTime:
		for _, e := range expr.List.List {
			k2, _, err := e.Check(refs, tableCols, alias)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}
			if k2 != sqltypes.KindString {
				return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("%s is not a string", expr.Text())
			}
			value, ok := e.(*ValueExpr)
			if !ok {
				continue
			}
			valueStr, ok := value.V.(string)
			if !ok {
				continue
			}
			valueTime, err := utils.ParseTime(valueStr)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}
			value.V = valueTime
			value.K = sqltypes.KindTime
		}
		elmKind2 = sqltypes.KindTime

	default:
		for _, e := range expr.List.List {
			k2, _, err := e.Check(refs, tableCols, alias)
			if err != nil {
				return sqltypes.KindError, sqltypes.KindError, err
			}
			if k2 == sqltypes.KindString {
				value, ok := e.(*ValueExpr)
				if !ok {
					continue
				}
				column, ok := expr.Expr.(*ColumnNameExpr)
				// column.Table is empty when the ColumnNameExpr is an alias and
				// the aliased expression is not a column. So it does not need to
				// translate names.
				if !ok || column.Table == "" {
					continue
				}
				id, err := nameToID(value, column, tableCols)
				if err != nil {
					if errors.Is(err, sqltypes.ErrOptionNotExists) {
						continue
					}
					return sqltypes.KindError, sqltypes.KindError, err
				}
				value.V = id
			}
			elmKind2 = k2
		}
	}

	switch elmKind2 {
	case sqltypes.KindString:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessString(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindFloat64:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessFloat(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindFloat32:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessFloat32(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindInt:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessInt(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindBool:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessBool(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindTime:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessTime(expr.List.List[i], expr.List.List[j])
		})
	}

	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func lessString(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	s1, _ := v1.V.(string)
	s2, _ := v2.V.(string)
	return s1 < s2
}

func lessFloat(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	f1, _ := v1.V.(float64)
	f2, _ := v2.V.(float64)
	return f1 < f2
}

func lessFloat32(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	f1, _ := sqltypes.ToFloat32(v1.V)
	f2, _ := sqltypes.ToFloat32(v2.V)
	return f1 < f2
}

func lessInt(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	f1, _ := v1.V.(int64)
	f2, _ := v2.V.(int64)
	return f1 < f2
}

func lessBool(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	b1, _ := v1.V.(bool)
	b2, _ := v2.V.(bool)
	if !b1 && b2 {
		return true
	}

	return false
}

func lessTime(expr1, expr2 ExprNode) bool {
	v1, _ := expr1.(*ValueExpr)
	v2, _ := expr2.(*ValueExpr)
	if v1 == nil || v2 == nil {
		return false
	}

	t1, _ := sqltypes.GetRealTime(v1.V)
	t2, _ := sqltypes.GetRealTime(v2.V)
	return t1.Unix() < t2.Unix()
}

func (expr *ExtendedSliceExpr) Walk(walker parser.Walker) {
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

// FormulaExpr represents a formula expression. Internally, all functions are
// delegated to the formula.AST package.
type FormulaExpr struct {
	V       string
	kind    sqltypes.Kind
	formula parser.ExprNode
}

func (expr *FormulaExpr) Text() string {
	return expr.V
}

func (expr *FormulaExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return expr.formula.Translate(info, buf)
}

func (expr *FormulaExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	expr.formula.Walk(walker)
}

func (expr *FormulaExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, interface{}, error) {
	if val := row.Get(expr.Text()); val != nil {
		return expr.kind, val, nil
	}
	k, v, err := expr.formula.Eval(row, nil)
	if err != nil {
		return sqltypes.KindNULL, nil, nil
	}
	return k, v, nil
}

func (expr *FormulaExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	binding := new(parser.SQLCheckBinding)
	binding.Tables = make(map[string]*parser.SQLTableRef)
	binding.Columns = tableCols
	for _, ref := range refs {
		binding.Tables[ref.BaseID+"."+ref.Name] = &parser.SQLTableRef{BaseID: ref.BaseID, TableID: ref.ID, Name: ref.Name}
	}
	kind, err := expr.formula.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	expr.kind = kind
	return kind, kind, nil
}

func (expr *FormulaExpr) Parse() error {
	formula, err := parser.Parse(expr.V)
	if err != nil {
		return err
	}
	expr.formula = formula
	return nil
}

// ImplicitSortKey provides an interface for ImplicitSortKey() method.
// ImplicitSortKey() method returns the implicit sort key for the expression,
// and a bool value that indicates whether the key exists.
// An implicit sort key is a column key that satisfies the following
// requirements:
//  1. The expression contains a column name expression.
//  2. The evaluation result of the expression does not change the order of the
//     column name expression's.
type ImplicitSortKey interface {
	ImplicitSortKey() (key string, exist bool)
}

func (expr *FormulaExpr) ImplicitSortKey() (string, bool) {
	if x, ok := expr.formula.(ImplicitSortKey); ok {
		return x.ImplicitSortKey()
	}
	return "", false
}

// ColumnDef describes a single column definition in CREATE TABLE / ADD COLUMN.
type ColumnDef struct {
	node
	Name     string
	DataType string
}

// CreateTableStmt represents a CREATE TABLE statement.
type CreateTableStmt struct {
	node
	IfNotExists bool
	Table       *TableName
	Columns     []*ColumnDef
}

// DropTableStmt represents a DROP TABLE statement.
type DropTableStmt struct {
	node
	IfExists bool
	Table    *TableName
}

// AlterTableAction is a marker interface for ALTER TABLE sub-actions.
type AlterTableAction interface {
	Node
	alterTableAction()
}

// AlterTableStmt represents an ALTER TABLE statement.
type AlterTableStmt struct {
	node
	Table  *TableName
	Action AlterTableAction
}

type RenameTableAction struct {
	node
	NewName *TableName
}

func (*RenameTableAction) alterTableAction() {}

type AddColumnAction struct {
	node
	IfNotExists bool
	Column      *ColumnDef
}

func (*AddColumnAction) alterTableAction() {}

type DropColumnAction struct {
	node
	IfExists   bool
	ColumnName string
}

func (*DropColumnAction) alterTableAction() {}

type RenameColumnAction struct {
	node
	OldName string
	NewName string
}

func (*RenameColumnAction) alterTableAction() {}

// CreateIndexStmt represents a CREATE [UNIQUE] INDEX statement.
type CreateIndexStmt struct {
	node
	Unique      bool
	IfNotExists bool
	IndexName   string
	Table       *TableName
	Columns     []string
}

// DropIndexStmt represents a DROP INDEX statement.
// IndexName holds the user-written index name or the system id (string literal).
type DropIndexStmt struct {
	node
	IfExists  bool
	IndexName string
}
