package ast

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

// ListFuncExpr is a SQL list function call.
// listElmt is the element type used to convert and compare values.
// ARRAY_POSITION reports KindInt from Check, so the list element type is stored separately.
type ListFuncExpr struct {
	Name string
	Args []ExprNode

	resultKind sqltypes.Kind
	resultElmt sqltypes.Kind
	listElmt   sqltypes.Kind
}

func (expr *ListFuncExpr) Text() string {
	parts := make([]string, len(expr.Args))
	for i, arg := range expr.Args {
		parts[i] = listArgText(arg)
	}
	return expr.Name + "(" + strings.Join(parts, ", ") + ")"
}

// Projections are keyed by Text, so different calls must render different text.
func listArgText(arg ExprNode) string {
	value, ok := arg.(*ValueExpr)
	if !ok {
		return arg.Text()
	}
	switch v := value.V.(type) {
	case string:
		return quoteSQLString(v)
	case []string:
		parts := make([]string, len(v))
		for i, elem := range v {
			parts[i] = quoteSQLString(elem)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case *sqltypes.SQLSlice:
		parts := make([]string, len(v.Elements))
		for i, elem := range v.Elements {
			switch x := elem.(type) {
			case string:
				parts[i] = quoteSQLString(x)
			// Whole floats keep ".0" so [1.0] and [1] render differently.
			case float64:
				parts[i] = fmt.Sprintf("%v", x)
				if !strings.ContainsAny(parts[i], ".e") {
					parts[i] += ".0"
				}
			default:
				parts[i] = fmt.Sprintf("%v", elem)
			}
		}
		return "[" + strings.Join(parts, ", ") + "]"
	default:
		return arg.Text()
	}
}

func quoteSQLString(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func (expr *ListFuncExpr) Translate(info *parser.TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, parser.ErrNotSupported
}

func (expr *ListFuncExpr) Walk(walker parser.Walker) {
	if !walker(expr) {
		return
	}
	for _, arg := range expr.Args {
		if arg != nil {
			arg.Walk(walker)
		}
	}
}

func (expr *ListFuncExpr) Check(refs map[string]*TableNameRef, tableCols map[string]sqltypes.Columns, alias map[string]AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	arity, ok := listFuncArity(expr.Name)
	if !ok {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("unknown list function: %s", expr.Name)
	}
	if len(expr.Args) != arity {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("invalid argument count: %v", expr.Text())
	}

	kinds := make([]sqltypes.Kind, len(expr.Args))
	elmts := make([]sqltypes.Kind, len(expr.Args))
	for i, arg := range expr.Args {
		kind, elmt, err := arg.Check(refs, tableCols, alias)
		if err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		kinds[i] = kind
		elmts[i] = elmt
	}
	if err := expr.rejectNested(); err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}

	switch expr.Name {
	case "CARDINALITY":
		if _, _, err := expr.resolveList(expr.Args[0], elmts[0]); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.resultKind = sqltypes.KindInt
		expr.resultElmt = sqltypes.KindInt
	case "ARRAY_TO_STRING":
		if _, _, err := expr.resolveList(expr.Args[0], elmts[0]); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if err := expr.requireString(kinds[1]); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.resultKind = sqltypes.KindString
		expr.resultElmt = sqltypes.KindString
	case "STRING_TO_ARRAY":
		if err := expr.requireString(kinds[0]); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		if err := expr.requireString(kinds[1]); err != nil {
			return sqltypes.KindError, sqltypes.KindError, err
		}
		expr.resultKind = sqltypes.KindSlice
		expr.resultElmt = sqltypes.KindString
		expr.listElmt = sqltypes.KindString
	case "ARRAY_APPEND", "ARRAY_REMOVE":
		return expr.checkListAndScalar(expr.Args[0], elmts[0], kinds[1], true)
	case "ARRAY_PREPEND":
		return expr.checkListAndScalar(expr.Args[1], elmts[1], kinds[0], true)
	case "ARRAY_POSITION":
		return expr.checkListAndScalar(expr.Args[0], elmts[0], kinds[1], false)
	case "ARRAY_REPLACE":
		return expr.checkReplace(elmts[0], kinds[1], kinds[2])
	case "ARRAY_CAT":
		return expr.checkCat(elmts[0], elmts[1])
	default:
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("unknown list function: %s", expr.Name)
	}
	return expr.resultKind, expr.resultElmt, nil
}

func (expr *ListFuncExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, any, error) {
	vals := make([]any, len(expr.Args))
	for i, arg := range expr.Args {
		_, val, err := arg.Eval(row)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		vals[i] = val
	}

	switch expr.Name {
	case "ARRAY_APPEND":
		return expr.evalAppend(vals[0], vals[1], false)
	case "ARRAY_PREPEND":
		return expr.evalAppend(vals[1], vals[0], true)
	case "ARRAY_CAT":
		return expr.evalCat(vals[0], vals[1])
	case "ARRAY_REMOVE":
		return expr.evalRemove(vals[0], vals[1])
	case "ARRAY_REPLACE":
		return expr.evalReplace(vals[0], vals[1], vals[2])
	case "CARDINALITY":
		elems, err := expr.asList(vals[0])
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		return expr.resultKind, int64(len(elems)), nil
	case "ARRAY_POSITION":
		return expr.evalPosition(vals[0], vals[1])
	case "ARRAY_TO_STRING":
		return expr.evalArrayToString(vals[0], vals[1])
	case "STRING_TO_ARRAY":
		return expr.evalStringToArray(vals[0], vals[1])
	default:
		return sqltypes.KindError, nil, fmt.Errorf("unknown list function: %s", expr.Name)
	}
}

func listFuncArity(name string) (int, bool) {
	switch name {
	case "ARRAY_REPLACE":
		return 3, true
	case "CARDINALITY":
		return 1, true
	case "ARRAY_APPEND", "ARRAY_PREPEND", "ARRAY_CAT", "ARRAY_REMOVE", "ARRAY_POSITION", "ARRAY_TO_STRING", "STRING_TO_ARRAY":
		return 2, true
	default:
		return 0, false
	}
}

func (expr *ListFuncExpr) rejectNested() error {
	var nested error
	for _, arg := range expr.Args {
		if nested != nil {
			break
		}
		arg.Walk(func(node parser.Walkable) bool {
			if nested != nil {
				return false
			}
			switch node.(type) {
			case *ListFuncExpr:
				nested = fmt.Errorf("list function cannot be nested: %v", expr.Text())
				return false
			case AggFuncNode:
				nested = fmt.Errorf("aggregate function cannot be used in list function: %v", expr.Text())
				return false
			}
			return true
		})
	}
	return nested
}

func (expr *ListFuncExpr) resolveList(arg ExprNode, elmt sqltypes.Kind) (bool, sqltypes.Kind, error) {
	switch x := arg.(type) {
	case *ColumnNameExpr:
		if x.Type != "list" {
			return false, sqltypes.KindNULL, fmt.Errorf("invalid list argument: %v", expr.Text())
		}
		return false, elmt, nil
	case *ValueExpr:
		if x.K == sqltypes.KindNULL {
			return true, sqltypes.KindNULL, nil
		}
		if strs, ok := x.V.([]string); ok {
			slice := sqltypes.NewSQLSlice(sqltypes.KindString)
			for _, s := range strs {
				slice.Elements = append(slice.Elements, s)
			}
			x.V = slice
			x.K = sqltypes.KindSlice
			return false, sqltypes.KindString, nil
		}
		slice, ok := x.V.(*sqltypes.SQLSlice)
		if !ok || x.K != sqltypes.KindSlice {
			return false, sqltypes.KindNULL, fmt.Errorf("invalid list argument: %v", expr.Text())
		}
		return false, slice.ElmtKind, nil
	default:
		return false, sqltypes.KindNULL, fmt.Errorf("invalid list argument: %v", expr.Text())
	}
}

func (expr *ListFuncExpr) requireString(kind sqltypes.Kind) error {
	if kind != sqltypes.KindString && kind != sqltypes.KindNULL {
		return fmt.Errorf("type mismatch: %v", expr.Text())
	}
	return nil
}

func validListElmt(kind sqltypes.Kind) bool {
	switch kind {
	case sqltypes.KindString, sqltypes.KindInt, sqltypes.KindFloat64, sqltypes.KindFloat32, sqltypes.KindBool, sqltypes.KindTime:
		return true
	default:
		return false
	}
}

func (expr *ListFuncExpr) checkListAndScalar(list ExprNode, listElmtFromCheck, scalar sqltypes.Kind, returnsList bool) (sqltypes.Kind, sqltypes.Kind, error) {
	if scalar == sqltypes.KindSlice {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	isNull, listElmt, err := expr.resolveList(list, listElmtFromCheck)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	elmt := listElmt
	if isNull {
		elmt = scalar
	}
	if returnsList && !validListElmt(elmt) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("cannot determine element type: %v", expr.Text())
	}
	if !checkColumnKindMatch(elmt, scalar) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	expr.listElmt = elmt
	if returnsList {
		expr.resultKind = sqltypes.KindSlice
		expr.resultElmt = elmt
	} else {
		expr.resultKind = sqltypes.KindInt
		expr.resultElmt = sqltypes.KindInt
	}
	return expr.resultKind, expr.resultElmt, nil
}

func (expr *ListFuncExpr) checkReplace(listElmtFromCheck, fromKind, toKind sqltypes.Kind) (sqltypes.Kind, sqltypes.Kind, error) {
	if fromKind == sqltypes.KindSlice || toKind == sqltypes.KindSlice {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	isNull, listElmt, err := expr.resolveList(expr.Args[0], listElmtFromCheck)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	elmt := listElmt
	if isNull {
		elmt = fromKind
	}
	if !validListElmt(elmt) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("cannot determine element type: %v", expr.Text())
	}
	if !checkColumnKindMatch(elmt, fromKind) || !checkColumnKindMatch(elmt, toKind) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	expr.listElmt = elmt
	expr.resultKind = sqltypes.KindSlice
	expr.resultElmt = elmt
	return expr.resultKind, expr.resultElmt, nil
}

func (expr *ListFuncExpr) checkCat(elmt0, elmt1 sqltypes.Kind) (sqltypes.Kind, sqltypes.Kind, error) {
	null1, e1, err := expr.resolveList(expr.Args[0], elmt0)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	null2, e2, err := expr.resolveList(expr.Args[1], elmt1)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	var elmt sqltypes.Kind
	if !null1 {
		elmt = e1
	} else if !null2 {
		elmt = e2
	} else {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("cannot determine element type: %v", expr.Text())
	}
	if !validListElmt(elmt) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("cannot determine element type: %v", expr.Text())
	}
	if !null2 && !checkColumnKindMatch(elmt, e2) {
		return sqltypes.KindError, sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	expr.listElmt = elmt
	expr.resultKind = sqltypes.KindSlice
	expr.resultElmt = elmt
	return expr.resultKind, expr.resultElmt, nil
}

func (expr *ListFuncExpr) asList(val any) ([]any, error) {
	if val == nil {
		return nil, nil
	}
	slice, ok := val.(*sqltypes.SQLSlice)
	if !ok || slice == nil {
		return nil, fmt.Errorf("invalid list value: %v", expr.Text())
	}
	return slice.Elements, nil
}

func (expr *ListFuncExpr) convertElem(val any) (any, error) {
	if val == nil {
		return nil, fmt.Errorf("NULL element: %v", expr.Text())
	}
	if _, ok := val.(sqltypes.Time); ok {
		t, _ := sqltypes.GetRealTime(val)
		val = t
	}
	converted, err := basemanager.ConvertListElement(expr.listElmt, val)
	if err != nil {
		return nil, fmt.Errorf("failed to convert value: %w", err)
	}
	return converted, nil
}

func prepareCompareValue(elmt sqltypes.Kind, val any) (any, error) {
	if elmt != sqltypes.KindTime {
		return val, nil
	}
	switch v := val.(type) {
	case string:
		return utils.ParseTime(v)
	case sqltypes.Time:
		t, _ := sqltypes.GetRealTime(v)
		return t, nil
	default:
		return val, nil
	}
}

func (expr *ListFuncExpr) listResult(elems []any) (sqltypes.Kind, any, error) {
	if len(elems) == 0 {
		return expr.resultKind, nil, nil
	}
	slice := sqltypes.NewSQLSlice(expr.listElmt)
	slice.Elements = elems
	return expr.resultKind, slice, nil
}

func (expr *ListFuncExpr) evalAppend(listVal, elemVal any, prepend bool) (sqltypes.Kind, any, error) {
	elems, err := expr.asList(listVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	elem, err := expr.convertElem(elemVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	out := make([]any, len(elems)+1)
	if prepend {
		out[0] = elem
		copy(out[1:], elems)
	} else {
		copy(out, elems)
		out[len(elems)] = elem
	}
	return expr.listResult(out)
}

func (expr *ListFuncExpr) evalCat(left, right any) (sqltypes.Kind, any, error) {
	a, err := expr.asList(left)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	b, err := expr.asList(right)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	out := make([]any, 0, len(a)+len(b))
	out = append(out, a...)
	for _, elem := range b {
		if _, ok := elem.(sqltypes.Time); ok {
			t, _ := sqltypes.GetRealTime(elem)
			elem = t
		}
		converted, err := basemanager.ConvertListElement(expr.listElmt, elem)
		if err != nil {
			return sqltypes.KindError, nil, fmt.Errorf("failed to convert value: %w", err)
		}
		out = append(out, converted)
	}
	return expr.listResult(out)
}

func (expr *ListFuncExpr) evalRemove(listVal, elemVal any) (sqltypes.Kind, any, error) {
	elems, err := expr.asList(listVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if elemVal == nil {
		return sqltypes.KindError, nil, fmt.Errorf("NULL element: %v", expr.Text())
	}
	prepared, err := prepareCompareValue(expr.listElmt, elemVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	out := make([]any, 0, len(elems))
	for _, elem := range elems {
		if sqltypes.CompareAscNF(elem, prepared) == 0 {
			continue
		}
		out = append(out, elem)
	}
	return expr.listResult(out)
}

func (expr *ListFuncExpr) evalReplace(listVal, fromVal, toVal any) (sqltypes.Kind, any, error) {
	elems, err := expr.asList(listVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if fromVal == nil || toVal == nil {
		return sqltypes.KindError, nil, fmt.Errorf("NULL element: %v", expr.Text())
	}
	prepared, err := prepareCompareValue(expr.listElmt, fromVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	to, err := expr.convertElem(toVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	out := make([]any, len(elems))
	for i, elem := range elems {
		if sqltypes.CompareAscNF(elem, prepared) == 0 {
			out[i] = to
		} else {
			out[i] = elem
		}
	}
	return expr.listResult(out)
}

func (expr *ListFuncExpr) evalPosition(listVal, elemVal any) (sqltypes.Kind, any, error) {
	elems, err := expr.asList(listVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if elemVal == nil {
		return sqltypes.KindError, nil, fmt.Errorf("NULL element: %v", expr.Text())
	}
	prepared, err := prepareCompareValue(expr.listElmt, elemVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	for i, elem := range elems {
		if sqltypes.CompareAscNF(elem, prepared) == 0 {
			return expr.resultKind, int64(i + 1), nil
		}
	}
	return expr.resultKind, nil, nil
}

func (expr *ListFuncExpr) evalArrayToString(listVal, delimVal any) (sqltypes.Kind, any, error) {
	if delimVal == nil {
		return expr.resultKind, nil, nil
	}
	delim, ok := delimVal.(string)
	if !ok {
		return sqltypes.KindError, nil, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	elems, err := expr.asList(listVal)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if len(elems) == 0 {
		return expr.resultKind, nil, nil
	}
	parts := make([]string, len(elems))
	for i, elem := range elems {
		text, err := formatListElement(elem)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		parts[i] = text
	}
	return expr.resultKind, strings.Join(parts, delim), nil
}

func (expr *ListFuncExpr) evalStringToArray(textVal, delimVal any) (sqltypes.Kind, any, error) {
	if textVal == nil || delimVal == nil {
		return expr.resultKind, nil, nil
	}
	text, ok := textVal.(string)
	if !ok {
		return sqltypes.KindError, nil, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	if text == "" {
		return expr.resultKind, nil, nil
	}
	delim, ok := delimVal.(string)
	if !ok {
		return sqltypes.KindError, nil, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	var parts []string
	if delim == "" {
		parts = []string{text}
	} else {
		parts = strings.Split(text, delim)
	}
	elems := make([]any, len(parts))
	for i, part := range parts {
		elems[i] = part
	}
	return expr.listResult(elems)
}

func formatListElement(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case time.Time:
		return x.Format(time.RFC3339Nano), nil
	case int64, float64, float32, bool:
		// Numbers and bools use the same JSON encoding as SELECT results.
		b, err := sonic.Marshal(x)
		if err != nil {
			return "", err
		}
		return string(b), nil
	default:
		return "", fmt.Errorf("invalid element %T", v)
	}
}
