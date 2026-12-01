package parser

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/shopspring/decimal"
)

type OpCode int

const (
	Mul OpCode = iota + 1
	Div
	Mod
	Plus
	Minus
	And
	Power
	GE
	GT
	LE
	LT
	NE
	EQ
)

var (
	ErrDivZero       = &utils.FormulaErr{Err: "#DIV/0"}
	ErrValue         = &utils.FormulaErr{Err: "#VALUE!"}
	ErrNum           = &utils.FormulaErr{Err: "#NUM!"}
	ErrNotApplicable = &utils.FormulaErr{Err: "#N/A"}
	ErrNaN           = &utils.FormulaErr{Err: "NaN"}

	ErrNotSupported = errors.New("not supported")
)

// Walker defines the interface for an ExprNode walker.
// If Walker returns false, subtree traversal on current node will stop.
type Walker func(Walkable) bool

// Walkable is the interface for ExprNodes that can be visited by a walker.
type Walkable interface {
	Walk(Walker)
}

type ResultType string

var (
	ResultTypeString = ResultType("string")
	ResultTypeNumber = ResultType("float64")
	ResultTypeDate   = ResultType("datetime")
	ResultTypeBool   = ResultType("bool")
	ResultTypeArray  = ResultType("array")
)

type ResultInfo struct {
	ResultType
	// If a formula column is just refer another column, it will contain a default column_data.
	// For other formulas like 'if()', the InheritedColumnData is nil.
	InheritedColumnData map[string]any
	OperatedColumns     []string
}

func collectOperatedColumns(exprs ...ExprNode) []string {
	var keys []string
	for _, expr := range exprs {
		if expr != nil {
			keys = append(keys, expr.CalcResultInfo().OperatedColumns...)
		}
	}
	return keys
}

// ExprNode is ast expression interface.
type ExprNode interface {
	Walkable
	Translator

	Text() string
	// Eval gets value of expression.
	// param1: the real data of row.
	// param2: a map for all FormulaNodes used by this formula..
	// return: the calculated value of the expression.
	Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error)
	// Check checks dependencies of expressions.
	// param1: the id of table.
	// param2: the base of key value.
	// param3: The (table, column) pairs that this formula depends on.
	Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error
	// SQLCheck is used for checking formulas in SQL query.
	// tableCols is a map from referenced table names to their column metadata.
	// We need a separate method from Check because SQL functions doesn't support link formulas.
	// So there is no need to pass in bases.
	SQLCheck(*SQLCheckBinding) (sqltypes.Kind, error)

	// When Dtable-server create a formula or link-formula column, we need set the result type for the new column.
	// So We use CalcResultInfo to get the final Result_Type and the InheritedColumnData.
	CalcResultInfo() ResultInfo
}

type SQLCheckBinding struct {
	Tables  map[string]*SQLTableRef
	Columns map[string]sqltypes.Columns
}

type SQLTableRef struct {
	BaseID  string
	TableID string
	Name    string
}

// FormulaNode contains the formulas this formula depends on.
// It also implements row cache for linked formula calculation.
type FormulaNode struct {
	TableID   string
	ColumnKey string
	// columns    []*sqltypes.Column
	Formula ExprNode
	// Mapping of column names referenced by formula
	Refs map[string]*ColumnNameExpr
	// The formula columns this formula depends on.
	Dependencies []*FormulaNode
	// tempMark and permMark are according to "depth-first search" algorithm
	// on https://en.wikipedia.org/wiki/Topological_sorting
	TempMark bool
	PermMark bool
}

// Translator is the interface that wraps the Translate method, which converts
// an AST to DuckDB SQL.
type Translator interface {
	// The TranslationInfo provides necessary infos for translating.
	// The bytes.Buffer holds the output SQL.
	Translate(*TranslationInfo, *bytes.Buffer) (sqltypes.Kind, error)
}

type TranslationInfo struct {
	// Language should be "sql" or "formula". It allows formula expressions to
	// distinguish current languages during translation.
	Language string

	// TableNameToIDs is an index to map table names to table ids.
	TableNameToIDs map[string]string

	// Formulas contains formula expressions from all referenced columns of
	// current query (including implicit referenced columns). Keys are formated
	// as "{TableID}.{ColumnKey}".
	// Nested formulas are resolved through this.
	Formulas map[string]ExprNode

	// TableCols is a map of table key to metadata of columns.
	TableCols map[string]sqltypes.Columns
}

func (i *TranslationInfo) SwitchLanguage() *TranslationInfo {
	other := *i
	other.Language = "formula"
	return &other
}

// convertNumber parses string to float.
// string may be "+123" "-123" ".123" "3.14"
// "+.123" "-.124" "123a" "3.14a123"
func convertNumber(value interface{}) (float64, error) {
	switch v := value.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case string:
		n, err := parseInitialNumber(v)
		if err != nil {
			return 0.0, ErrValue
		}
		return n, nil
	case bool:
		if v {
			return 1.0, nil
		}
		return 0.0, nil
	case sqltypes.Time:
		timeStr := v.String()
		return convertNumber(timeStr)
	case *sqltypes.SQLSlice:
		_, displayValue := getDisplayValue(value)
		return convertNumber(displayValue)
	case nil:
		return 0.0, nil
	}

	return 0.0, ErrValue
}

// use the first linked row to calculate formula.
func getDisplayValue(v interface{}) (sqltypes.Kind, interface{}) {
	sqlSlice, ok := v.(*sqltypes.SQLSlice)
	if !ok {
		return sqltypes.KindError, nil
	}

	if len(sqlSlice.Elements) > 0 {
		if e, ok := sqlSlice.Elements[0].(*sqltypes.LinkedRow); ok {
			return sqlSlice.DisplayValKind, e.DisplayValue
		} else {
			return sqlSlice.ElmtKind, sqlSlice.Elements[0]
		}
	}
	return sqlSlice.ElmtKind, nil
}

func convertNumberNotNull(value interface{}) (float64, error) {
	if value == nil || value == "" {
		return 0.0, ErrValue
	}

	return convertNumber(value)
}

func parseInitialNumber(str string) (float64, error) {
	var slice []rune
	var isDot bool
	var isPercent bool

	str = strings.TrimSpace(str)
	if str == "" {
		return 0, nil
	}
	if boolean, err := strconv.ParseBool(str); err == nil {
		if boolean {
			return 1.0, nil
		} else {
			return 0.0, nil
		}
	}

	for i, e := range str {
		if i == 0 {
			if e == '+' || e == '-' || (e >= '0' && e <= '9') {
				slice = append(slice, e)
			} else if e == '.' {
				isDot = true
			} else {
				return 0, ErrValue
			}
			continue
		}
		if e >= '0' && e <= '9' {
			slice = append(slice, e)
		} else if e == '.' {
			if isDot {
				break
			}
			isDot = true
			slice = append(slice, e)
		} else {
			break
		}
		continue
	}
	if str[len(str)-1] == '%' {
		isPercent = true
	}

	n, err := strconv.ParseFloat(string(slice), 64)
	if err == nil && isPercent {
		return n / 100, err
	}
	return n, err
}

func convertString(value interface{}) (string, error) {
	var str string
	switch v := value.(type) {
	case float32, float64, int64:
		str = fmt.Sprint(value)
		return str, nil
	case string:
		return v, nil
	case bool:
		if v {
			str = "true"
		} else {
			str = "false"
		}
		return str, nil
	case time.Time:
		return v.Format("2006-01-02"), nil
	case sqltypes.Time:
		// always return with ISO format
		return v.ConvertISOStandard(), nil
	case *sqltypes.SQLSlice:
		_, displayValue := getDisplayValue(value)
		return convertString(displayValue)
	case nil:
		return "", nil
	}
	return "", ErrValue
}

func convertStringNotNull(value interface{}) (string, error) {
	if value == nil || value == "" {
		return "", ErrValue
	}
	return convertString(value)
}

type ExprList struct {
	List []ExprNode
}

func (list *ExprList) Text() string {
	var str string
	for i, e := range list.List {
		if i > 0 {
			str += ","
		}
		str += e.Text()
	}
	return str
}

type ValueExpr struct {
	K       sqltypes.Kind
	V       interface{}
	Paramed bool
}

func (expr *ValueExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	return nil
}

func (expr *ValueExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	return expr.K, nil
}

func (expr *ValueExpr) Text() string {
	return fmt.Sprint(expr.V)
}

func (expr *ValueExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	switch x := expr.V.(type) {
	case sqltypes.Time:
		buf.WriteString("'")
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
		return sqltypes.KindError, ErrNotSupported
	}
	return expr.K, nil
}

func (expr *ValueExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	return expr.K, expr.V, nil
}

func (expr *ValueExpr) Walk(walker Walker) {
	walker(expr)
}

func (expr *ValueExpr) CalcResultInfo() ResultInfo {
	res := ResultInfo{}
	if expr.K == sqltypes.KindBool {
		res.ResultType = ResultTypeBool
	} else if expr.K == sqltypes.KindFloat64 {
		res.ResultType = ResultTypeNumber
	} else {
		res.ResultType = ResultTypeString
	}
	return res
}

type ColumnNameExpr struct {
	Name        string
	Key         string
	TableID     string
	kind        sqltypes.Kind
	column      *sqltypes.Column
	idNameMap   map[string]sqltypes.OptionItem // Reduce the overhead of duplicate generation
	colRealType string
	colMetaData interface{}
}

func (expr *ColumnNameExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	// check if column is exist.
	t, err := kvBase.GetTableByID(tblID, false, nil)
	if err != nil {
		err := fmt.Errorf("no such table %s in base %s: %w", tblID, kvBase.ID, err)
		return err
	}

	column, ok := t.ColumnsByName[expr.Name]
	if !ok {
		err := fmt.Errorf("no such column: %s", expr.Name)
		return err
	}
	if column.LinkResolveError != nil {
		return column.LinkResolveError
	}
	expr.kind = column.Kind

	expr.Key = column.Key
	expr.column = column
	expr.colRealType, expr.colMetaData = expr.column.RealColumnTypeAndData()

	if expr.colRealType == "multiple-select" || expr.colRealType == "single-select" {
		expr.idNameMap = sqltypes.OptionIDNameItemMap(expr.colMetaData)
	}

	expr.TableID = tblID

	key := expr.TableID + expr.Key
	refs[key] = expr

	return nil
}

func (expr *ColumnNameExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	return sqltypes.KindError, fmt.Errorf("invalid column name expr")
}

func (expr *ColumnNameExpr) Text() string {
	if expr.TableID == "" {
		return expr.Name
	}
	return expr.TableID + "." + expr.Name
}

func (expr *ColumnNameExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if info.Language != "formula" {
		return sqltypes.KindError, ErrNotSupported
	}

	if expr.column.Type == "formula" {
		ref, ok := info.Formulas[expr.TableID+"."+expr.Key]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to find the formula expression of column %s in table %s", expr.Key, expr.TableID)
		}
		if ifExpr, ok := ref.(*IfExpr); ok {
			ifExpr.Kind = expr.column.Kind
		}
		if ifsExpr, ok := ref.(*IfsExpr); ok {
			ifsExpr.Kind = expr.column.Kind
		}
		return ref.Translate(info, buf)
	}

	fmt.Fprintf(buf, "%q.%q", expr.TableID, expr.Key)
	return expr.kind, nil
}

// The returned kind is always set to the column kind, even if the actual result of the column is not in that kind.
// This is to avoid braking type checking when the result is used in another formula. The only exception is when there is error when calculating the formula.
func (expr *ColumnNameExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	key := expr.TableID + expr.Key
	node, exist := formulas[key]
	if !exist {
		value := row.Get(expr.Key)
		return expr.convertToScalarValue(value)
	}

	exist = row.Exist(expr.Key)
	if exist {
		value := row.Get(expr.Key)
		err, ok := value.(error)
		if ok {
			return sqltypes.KindError, nil, err
		}
		return expr.convertToScalarValue(value)
	}

	_, v, err := node.Formula.Eval(row, formulas)
	if err != nil {
		row.Set(expr.Key, err)
		return sqltypes.KindError, nil, err
	}

	row.Set(expr.Key, v)
	return expr.convertToScalarValue(v)
}

func (expr *ColumnNameExpr) convertToScalarValue(val interface{}) (sqltypes.Kind, interface{}, error) {
	// When the column is a checkbox, convert nil value to false.
	if val == nil && expr.kind == sqltypes.KindBool {
		return expr.kind, false, nil
	}

	resultKind := expr.kind
	var err error
	if expr.colRealType == "multiple-select" || expr.colRealType == "single-select" {
		val, err = ConvertSelectToScalar(expr.kind, val, expr.idNameMap)
		if err != nil {
			return sqltypes.KindError, val, ErrValue
		}
		resultKind = sqltypes.KindString
	}

	if resultKind == sqltypes.KindSlice {
		if val != nil {
			s, ok := val.(*sqltypes.SQLSlice)
			if !ok {
				return sqltypes.KindError, val, ErrValue
			}
			if len(s.Elements) > 1 {
				resultKind, val = convertSliceToScalar(expr.colRealType, s)
			} else {
				resultKind, val = getDisplayValue(val)
			}
		} else {
			resultKind = expr.column.ElmtKind
		}
	}

	switch resultKind {
	case sqltypes.KindOther:
		resultKind = sqltypes.KindString
		val, err = ConvertKindOtherToStr(expr.colRealType, val, expr.colMetaData)
		if err != nil {
			return sqltypes.KindError, val, ErrValue
		}
	case sqltypes.KindInt, sqltypes.KindFloat32:
		if val != nil {
			val, err = convertNumber(val)
			if err != nil {
				return sqltypes.KindError, nil, err
			}
		}
		// During formula calculations, referenced columns of type int and float32 are always converted to float64.
		resultKind = sqltypes.KindFloat64
	case sqltypes.KindTime:
		format := expr.column.GetTimeFormat()
		// reference another formula returns a date, we use the current column's format
		switch timeVal := val.(type) {
		case sqltypes.Time:
			return resultKind, sqltypes.Time{FormatStr: format, Time: timeVal.Time}, nil
		// reference a date column
		case time.Time:
			return resultKind, sqltypes.Time{FormatStr: format, Time: timeVal}, nil
		}
	}

	return resultKind, val, nil
}

func (expr *ColumnNameExpr) Walk(walker Walker) {
	walker(expr)
}

func (expr *ColumnNameExpr) CalcResultInfo() ResultInfo {
	res := lookupColumnResultInfo(expr.column)
	res.OperatedColumns = []string{expr.column.Key}
	return res
}

func lookupColumnResultInfo(col *sqltypes.Column) ResultInfo {
	realType, _ := col.RealColumnTypeAndData()

	res := ResultInfo{}
	switch realType {
	case "float64", "float32", "int64", "duration", "rate":
		res.ResultType = ResultTypeNumber
		res.InheritedColumnData = getValidColumnDataByLookColumn(col.Type, col.Data)
		return res
	case "datetime", "ctime", "mtime":
		res.ResultType = ResultTypeDate
		res.InheritedColumnData = getValidColumnDataByLookColumn(col.Type, col.Data)
		return res
	}

	data, _ := col.Data.(map[string]interface{})
	switch col.Type {
	case "auto-link", "formula", "link-formula":
		var result_type string
		if len(data) > 0 {
			result_type, _ = data["result_type"].(string)
		}
		if col.Type == "auto-link" || result_type == "array" {
			// For link or formula that returns an array, the result is always converted to string.
			// So the result_type is also set as string.
			res.ResultType = ResultTypeString
			res.InheritedColumnData = getValidColumnDataByLookColumn(col.Type, col.Data)
			return res
		}
		//we just return the original result_type
		if result_type != "" {
			switch result_type {
			case "float64", "float32", "int64":
				res.ResultType = ResultTypeNumber
			default:
				res.ResultType = ResultType(result_type)
			}
			res.InheritedColumnData = getValidColumnDataByLookColumn(col.Type, col.Data)
			return res
		}
		res.ResultType = ResultTypeString
		return res
	case "bool":
		res.ResultType = ResultTypeBool
		return res
	default:
		res.ResultType = ResultTypeString
		return res
	}
}

var (
	VALID_ARRAY_DATA_KEYS = map[string][]string{
		"single-select": {"options"},
		"multi-select":  {"options"},
		"float64": {
			"format", "currency_symbol", "currency_symbol_position", "decimal",
			"enable_precision", "precision", "thousands", "duration_format",
		},
		"datetime":    {"format"},
		"geolocation": {"geo_format", "lang"},
		"duration":    {"format", "duration_format"},
		"rate":        {"rate_max_number", "rate_style_color", "rate_style_type"},
		"bool":        {"checkbox_style"},
	}
)

func getValidColumnDataByLookColumn(col_type string, data any) map[string]any {
	if col_type == "ctime" || col_type == "mtime" {
		return map[string]any{"format": "YYYY-MM-DD HH:mm:ss"}
	}
	col_data, _ := data.(map[string]any)
	if len(col_data) == 0 {
		return nil
	}
	var validKeys []string
	if col_type == "formula" || col_type == "link-formula" || col_type == "auto-link" {
		result_type, _ := col_data["result_type"].(string)
		if result_type == "array" {
			if array_data, ok := col_data["array_data"]; ok {
				if array_data_mp, ok := array_data.(map[string]any); ok {
					res := map[string]any{}
					maps.Copy(res, array_data_mp)
					return res
				}
			}
		}
		validKeys = VALID_ARRAY_DATA_KEYS[result_type]
	} else {
		validKeys = VALID_ARRAY_DATA_KEYS[col_type]
	}
	if len(validKeys) == 0 {
		return nil
	}
	valid_column_data := map[string]any{}
	for _, k := range validKeys {
		if v, ok := col_data[k]; ok {
			valid_column_data[k] = v
		}
	}
	return valid_column_data
}

type SQLColumnExpr struct {
	Name      string
	Key       string
	Type      string
	Data      interface{}
	TableID   string
	TableName string
	BaseID    string
	kind      sqltypes.Kind
	// The JoinIndex represents the index of the table containing the current column, specifically intended for use in Join operations.
	// It will be set at the time of Walk.
	JoinIndex int
}

func (expr *SQLColumnExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	return fmt.Errorf("invalid sql column expr")
}

func (expr *SQLColumnExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	col, err := expr.findColumn(binding)
	if err != nil {
		return sqltypes.KindError, err
	}

	expr.Key = col.Key
	expr.Type, expr.Data = col.RealColumnTypeAndData()
	expr.kind = col.Kind
	if expr.kind == sqltypes.KindInt || expr.kind == sqltypes.KindFloat32 {
		expr.kind = sqltypes.KindFloat64
	}
	return expr.kind, nil
}

func (expr *SQLColumnExpr) findColumn(binding *SQLCheckBinding) (*sqltypes.Column, error) {
	if expr.BaseID != "" {
		table := binding.Tables[expr.BaseID+"."+expr.TableName]
		if table == nil {
			return nil, fmt.Errorf("no such table %s", expr.TableName)
		}
		columns := binding.Columns[expr.BaseID+"."+expr.TableName]
		if columns == nil {
			return nil, fmt.Errorf("no such table %s", expr.TableName)
		}
		column, ok := columns[expr.Name]
		if !ok {
			return nil, fmt.Errorf("no such column: %s", expr.Name)
		}
		expr.TableID = table.TableID
		expr.BaseID = table.BaseID
		return column, nil
	}

	var tableRefs []*SQLTableRef
	for _, ref := range binding.Tables {
		if expr.TableName == ref.Name {
			tableRefs = append(tableRefs, ref)
		} else if expr.TableName == "" {
			tableRefs = append(tableRefs, ref)
		}
	}

	if expr.TableName != "" && len(tableRefs) == 0 {
		return nil, fmt.Errorf("no such table: %s", expr.TableName)
	}

	var found bool
	var table *SQLTableRef
	var column *sqltypes.Column
	for _, tblRef := range tableRefs {
		columns, ok := binding.Columns[tblRef.BaseID+"."+tblRef.Name]
		if !ok {
			continue
		}
		col, ok := columns[expr.Name]
		if !ok {
			continue
		}
		if found {
			return nil, fmt.Errorf("column %s is ambiguous", expr.Name)
		}
		found = true
		table = tblRef
		column = col
	}
	if column == nil {
		return nil, fmt.Errorf("no such column: %s", expr.Name)
	}
	expr.BaseID = table.BaseID
	expr.TableID = table.TableID
	expr.TableName = table.Name
	return column, nil
}

func (expr *SQLColumnExpr) Text() string {
	if expr.TableName == "" {
		return expr.Name
	}
	return expr.TableName + "." + expr.Name
}

func (expr *SQLColumnExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if info.Language != "sql" {
		return sqltypes.KindError, ErrNotSupported
	}

	if expr.Type == "formula" {
		tableID := info.TableNameToIDs[expr.TableName]
		ref, ok := info.Formulas[tableID+"."+expr.Key]
		if !ok {
			return sqltypes.KindError, fmt.Errorf("failed to find the formula expression of column %s in table %s", expr.Key, expr.TableName)
		}
		if ifExpr, ok := ref.(*IfExpr); ok {
			ifExpr.Kind = expr.kind
		}
		if ifsExpr, ok := ref.(*IfsExpr); ok {
			ifsExpr.Kind = expr.kind
		}
		return ref.Translate(info.SwitchLanguage(), buf)
	}

	fmt.Fprintf(buf, "%q.%q", expr.TableID, expr.Key)
	return expr.kind, nil
}

func (expr *SQLColumnExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	var value interface{}
	if jointRow, ok := row.(*sqltypes.JointRow); ok {
		value = jointRow.Gets(expr.JoinIndex, expr.Key)
	} else {
		value = row.Get(expr.Key)
	}
	kind := expr.kind
	if kind == sqltypes.KindFloat64 && value != nil {
		if number, ok := sqltypes.ToFloat64(value); ok {
			value = number
		}
	}
	if kind == sqltypes.KindSlice {
		kind, value = getDisplayValue(value)
	}
	if kind == sqltypes.KindTime {
		if val, ok := value.(time.Time); ok {
			return kind, sqltypes.NewDateTime(val), nil
		}
	}
	return kind, value, nil
}

func (expr *SQLColumnExpr) Walk(walker Walker) {
	walker(expr)
}
func (expr *SQLColumnExpr) CalcResultInfo() ResultInfo {
	// this should never be called.
	return ResultInfo{}
}

type BinaryOpExpr struct {
	Op OpCode
	L  ExprNode
	R  ExprNode
}

func (expr *BinaryOpExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.L.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.R.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}

	return nil
}

func (expr *BinaryOpExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	lKind, err := expr.L.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	rKind, err := expr.R.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	switch expr.Op {
	case Mul, Div, Mod, And, Power:
		return lKind, nil
	case GE, GT, LE, LT, NE, EQ:
		return sqltypes.KindBool, nil
	case Plus:
		if lKind == sqltypes.KindTime || rKind == sqltypes.KindTime {
			return sqltypes.KindTime, nil
		} else if lKind == sqltypes.KindDuration {
			return sqltypes.KindDuration, nil
		} else {
			return sqltypes.KindFloat64, nil
		}
	case Minus:
		if lKind == sqltypes.KindTime && rKind == sqltypes.KindTime {
			return sqltypes.KindFloat64, nil
		} else if lKind == sqltypes.KindTime {
			return sqltypes.KindTime, nil
		} else if lKind == sqltypes.KindDuration {
			return sqltypes.KindDuration, nil
		} else {
			return sqltypes.KindFloat64, nil
		}
	}
	return sqltypes.KindError, nil
}

func (expr *BinaryOpExpr) text() string {
	switch expr.Op {
	case Plus:
		return " + "
	case Minus:
		return " - "
	case Mul:
		return " * "
	case Div:
		return " / "
	case Mod:
		return " % "
	case Power:
		return " ^ "
	case GT:
		return " > "
	case LT:
		return " < "
	case GE:
		return " >= "
	case LE:
		return " <= "
	case EQ:
		return " = "
	case NE:
		return " <> "
	case And:
		return " & "
	default:
		return " "
	}
}

func (expr *BinaryOpExpr) Text() string {
	return expr.L.Text() + expr.text() + expr.R.Text()
}

func (expr *BinaryOpExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if info.Language == "sql" {
		buf.WriteString("(")
		kindL, err := expr.L.Translate(info, buf)
		if err != nil {
			return kindL, err
		}
		buf.WriteString(expr.text())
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

	var result sqltypes.Kind
	buf.WriteString("(")
	switch expr.Op {
	case Plus, Minus:
		// The kinds of expr.L and expr.R will be retrieved first.
		bufL := new(bytes.Buffer)
		kindL, err := expr.L.Translate(info, bufL)
		if err != nil {
			return kindL, err
		}
		bufR := new(bytes.Buffer)
		kindR, err := expr.R.Translate(info, bufR)
		if err != nil {
			return kindR, err
		}

		switch {
		// (KindDuration - KindTime) is not supported
		case expr.Op == Minus && kindL == sqltypes.KindDuration && kindR == sqltypes.KindTime:
			return sqltypes.KindError, ErrNotSupported

		// (KindDuration + KindTime) will be converted to (KindTime + KindDuration)
		case expr.Op == Plus && kindL == sqltypes.KindDuration && kindR == sqltypes.KindTime:
			kindL, kindR = kindR, kindL
			bufL, bufR = bufR, bufL
			fallthrough

		// (KindTime +- KindDuration)
		case kindL == sqltypes.KindTime && kindR == sqltypes.KindDuration:
			t := CastToTimestamp(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
				kind, err := CastToTimestamp(TrStr(kindL, bufL.String())).Translate(i, b)
				if err != nil {
					return kind, err
				}
				b.WriteString(" + INTERVAL 1 SECOND * ")
				kind, err = CastToInteger(TrStr(kindR, bufR.String())).Translate(i, b)
				if err != nil {
					return kind, err
				}
				return sqltypes.KindTime, nil
			}))
			kind, err := t.Translate(info, buf)
			if err != nil {
				return kind, err
			}
			result = sqltypes.KindTime

		// (KindFloat64 - KindTime) is not supported
		case expr.Op == Minus && kindL == sqltypes.KindFloat64 && kindR == sqltypes.KindTime:
			return sqltypes.KindError, ErrNotSupported

		// (KindFloat64 + KindTime) will be converted to (KindTime + KindFloat64)
		case expr.Op == Plus && kindL == sqltypes.KindFloat64 && kindR == sqltypes.KindTime:
			kindL, kindR = kindR, kindL
			bufL, bufR = bufR, bufL
			fallthrough

		// (KindTime +- KindFloat64)
		case kindL == sqltypes.KindTime && kindR == sqltypes.KindFloat64:
			t := CastToTimestamp(TrFunc(func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
				kind, err := CastToTimestamp(TrStr(kindL, bufL.String())).Translate(i, b)
				if err != nil {
					return kind, err
				}
				b.WriteString(" + INTERVAL 1 DAY * ")
				kind, err = CastToInteger(TrStr(kindR, bufR.String())).Translate(i, b)
				if err != nil {
					return kind, err
				}
				return sqltypes.KindTime, nil
			}))
			kind, err := t.Translate(info, buf)
			if err != nil {
				return kind, err
			}
			result = sqltypes.KindTime

		// (KindFloat64 +- KindFloat64)
		case (kindL == sqltypes.KindFloat64 ||
			kindL == sqltypes.KindString ||
			kindL == sqltypes.KindBool ||
			kindL == sqltypes.KindDuration) &&
			(kindR == sqltypes.KindFloat64 ||
				kindR == sqltypes.KindString ||
				kindR == sqltypes.KindBool ||
				kindR == sqltypes.KindDuration):
			kind, err := CastToDouble(TrStr(kindL, bufL.String())).Translate(info, buf)
			if err != nil {
				return kind, err
			}
			buf.WriteString(expr.text())
			kind, err = CastToDouble(TrStr(kindR, bufR.String())).Translate(info, buf)
			if err != nil {
				return kind, err
			}
			result = sqltypes.KindFloat64

		default:
			return sqltypes.KindError, ErrNotSupported
		}

	case Mul, Div, Mod, Power:
		kindL, err := CastToDouble(expr.L).Translate(info, buf)
		if err != nil {
			return kindL, err
		}
		buf.WriteString(expr.text())
		kindR, err := CastToDouble(expr.R).Translate(info, buf)
		if err != nil {
			return kindR, err
		}
		result = sqltypes.KindFloat64

	case GT, LT, GE, LE, EQ, NE:
		kindL, err := expr.L.Translate(info, buf)
		if err != nil {
			return kindL, err
		}
		buf.WriteString(expr.text())
		kindR, err := expr.R.Translate(info, buf)
		if err != nil {
			return kindR, err
		}
		result = sqltypes.KindBool

	case And:
		kindL, err := CastToVarchar(expr.L).Translate(info, buf)
		if err != nil {
			return kindL, err
		}
		buf.WriteString(" || ")
		kindR, err := CastToVarchar(expr.R).Translate(info, buf)
		if err != nil {
			return kindR, err
		}
		result = sqltypes.KindString

	default:
		return sqltypes.KindError, ErrNotSupported
	}
	buf.WriteString(")")

	return result, nil
}

func (expr *BinaryOpExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	lk, lv, err := expr.L.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	rk, rv, err := expr.R.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	return expr.binaryOp(lk, rk, lv, rv)
}

func (expr *BinaryOpExpr) binaryOp(lk, rk sqltypes.Kind, lv, rv interface{}) (sqltypes.Kind, interface{}, error) {
	var n1, n2 float64
	var v1, v2 string
	var t1, t2 sqltypes.Time
	var err error

	// The kind is slice when the formula is a link formula {link.column}. In such case we have to retrieve the first element of the slice.
	// All other formulas return a scalar kind.
	if lk == sqltypes.KindSlice {
		lk, lv = getDisplayValue(lv)
		if lk == sqltypes.KindError {
			return sqltypes.KindError, nil, ErrValue
		}
	}

	if rk == sqltypes.KindSlice {
		rk, rv = getDisplayValue(rv)
		if rk == sqltypes.KindError {
			return sqltypes.KindError, nil, ErrValue
		}
	}
	if expr.Op != Plus && expr.Op != Minus && expr.Op != Mul && expr.Op != Div {
		if lk == rk || (lk == sqltypes.KindFloat64 && rk == sqltypes.KindDuration) ||
			(lk == sqltypes.KindDuration && rk == sqltypes.KindFloat64) {
			if lk == sqltypes.KindFloat64 || lk == sqltypes.KindDuration || lk == sqltypes.KindBool {
				n1, err = convertNumber(lv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
				n2, err = convertNumber(rv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
			} else if lk == sqltypes.KindString {
				v1, err = convertString(lv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
				v2, err = convertString(rv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
			} else if lk == sqltypes.KindTime {
				t1, err = convertTime(lv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
				t2, err = convertTime(rv)
				if err != nil {
					return sqltypes.KindError, nil, err
				}
			}
		} else if expr.Op != And {
			return sqltypes.KindError, nil, ErrValue
		}
	}

	switch expr.Op {
	case Mul:
		if (lk == sqltypes.KindFloat64 || lk == sqltypes.KindString || lk == sqltypes.KindDuration) &&
			(rk == sqltypes.KindFloat64 || rk == sqltypes.KindString || rk == sqltypes.KindDuration) {
			n1, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			n2, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			value := n1 * n2
			return sqltypes.KindFloat64, value, nil
		}
		return sqltypes.KindError, nil, ErrValue
	case Div:
		if (lk == sqltypes.KindFloat64 || lk == sqltypes.KindString || lk == sqltypes.KindDuration) &&
			(rk == sqltypes.KindFloat64 || rk == sqltypes.KindString || rk == sqltypes.KindDuration) {
			n1, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			n2, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			if n2 == 0 {
				return sqltypes.KindError, nil, ErrDivZero
			}
			value := n1 / n2
			return sqltypes.KindFloat64, value, nil
		}
		return sqltypes.KindError, nil, ErrValue
	case Mod:
		if n2 == 0 {
			return sqltypes.KindError, nil, ErrDivZero
		}
		value := math.Mod(n1, n2)
		return sqltypes.KindFloat64, value, nil
	case Plus:
		if lk == sqltypes.KindTime && (rk == sqltypes.KindFloat64 || rk == sqltypes.KindBool || rk == sqltypes.KindString) {
			// date + number
			t, ok := sqltypes.GetSqltypesTime(lv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			n, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.AddDate(0, 0, int(n))
			return sqltypes.KindTime, newT, nil
		} else if (lk == sqltypes.KindFloat64 || lk == sqltypes.KindBool || lk == sqltypes.KindString) && rk == sqltypes.KindTime {
			// number + date
			n, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			t, ok := sqltypes.GetSqltypesTime(rv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.AddDate(0, 0, int(n))
			return sqltypes.KindTime, newT, nil
		} else if lk == sqltypes.KindTime && rk == sqltypes.KindDuration {
			// date + duration
			t, ok := sqltypes.GetSqltypesTime(lv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			n, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.Add(time.Duration(n) * time.Second)
			return sqltypes.KindTime, newT, nil
		} else if rk == sqltypes.KindTime && lk == sqltypes.KindDuration {
			// duration + date
			n, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			t, ok := sqltypes.GetSqltypesTime(rv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.Add(time.Duration(n) * time.Second)
			return sqltypes.KindTime, newT, nil
		} else if (lk == sqltypes.KindFloat64 || lk == sqltypes.KindBool || lk == sqltypes.KindDuration || lk == sqltypes.KindString) &&
			(rk == sqltypes.KindFloat64 || rk == sqltypes.KindBool || rk == sqltypes.KindDuration || rk == sqltypes.KindString) {
			// number + number(include duration)
			n1, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			n2, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			value := n1 + n2
			return sqltypes.KindFloat64, value, nil
		}
		return sqltypes.KindError, nil, ErrValue
	case Minus:
		if lk == sqltypes.KindTime && (rk == sqltypes.KindFloat64 || rk == sqltypes.KindBool || rk == sqltypes.KindString) {
			// date - number
			t, ok := sqltypes.GetSqltypesTime(lv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			n, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.AddDate(0, 0, int(-n))
			return sqltypes.KindTime, newT, nil
		} else if lk == sqltypes.KindTime && rk == sqltypes.KindDuration {
			// date - duration
			t, ok := sqltypes.GetSqltypesTime(lv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			n, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			newT := t.Add(time.Duration(-n) * time.Second)
			return sqltypes.KindTime, newT, nil
		} else if lk == sqltypes.KindTime && rk == sqltypes.KindTime {
			// date - date
			t1, ok := sqltypes.GetSqltypesTime(lv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			t2, ok := sqltypes.GetSqltypesTime(rv)
			if !ok {
				return sqltypes.KindError, nil, ErrValue
			}
			day := t1.Sub(t2).Hours() / 24
			// we keep 2 decimal places and round
			return sqltypes.KindFloat64, utils.DecimalRound(day, 2), nil
		} else if (lk == sqltypes.KindFloat64 || lk == sqltypes.KindBool || lk == sqltypes.KindDuration || lk == sqltypes.KindString) &&
			(rk == sqltypes.KindFloat64 || rk == sqltypes.KindBool || rk == sqltypes.KindDuration || rk == sqltypes.KindString) {
			// number - number(include duration)
			n1, err := convertNumber(lv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			n2, err := convertNumber(rv)
			if err != nil {
				return sqltypes.KindError, nil, ErrValue
			}
			value := n1 - n2
			return sqltypes.KindFloat64, value, nil
		}
		return sqltypes.KindError, nil, ErrValue
	case And:
		v1, err = formatForConcatenate(lk, lv, expr.L)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		v2, err = formatForConcatenate(rk, rv, expr.R)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		value := v1 + v2
		return sqltypes.KindString, value, nil
	case Power:
		value := math.Pow(n1, n2)
		return sqltypes.KindFloat64, value, nil
	case GE:
		switch lk {
		case sqltypes.KindString:
			if v1 >= v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindTime:
			if t1.Unix() >= t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 >= n2 || isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	case GT:
		switch lk {
		case sqltypes.KindString:
			if v1 > v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindTime:
			if t1.Unix() > t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 > n2 && !isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	case LE:
		switch lk {
		case sqltypes.KindString:
			if v1 <= v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindTime:
			if t1.Unix() <= t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 <= n2 || isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	case LT:
		switch lk {
		case sqltypes.KindString:
			if v1 < v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindTime:
			if t1.Unix() < t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 < n2 && !isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	case NE:
		switch lk {
		case sqltypes.KindTime:
			if t1.Unix() != t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindString:
			if v1 != v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 != n2 && !isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	case EQ:
		switch lk {
		case sqltypes.KindSlice:
			if v1 == v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindTime:
			if t1.Unix() == t2.Unix() {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		case sqltypes.KindString:
			if v1 == v2 {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		default:
			if n1 == n2 || isNumEqual(n1, n2) {
				return sqltypes.KindBool, true, nil
			}
			return sqltypes.KindBool, false, nil
		}
	}

	return sqltypes.KindError, nil, ErrValue
}

func isNumEqual(n1 float64, n2 float64) bool {
	return math.Abs(n1-n2) < 0.00001
}

func (expr *BinaryOpExpr) Walk(walker Walker) {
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

func (expr *BinaryOpExpr) CalcResultInfo() ResultInfo {
	lRes := expr.L.CalcResultInfo()
	rRes := expr.R.CalcResultInfo()
	var res = ResultInfo{
		OperatedColumns: append(lRes.OperatedColumns, rRes.OperatedColumns...),
	}
	switch expr.Op {
	case Mul, Div, Mod, Power:
		res.ResultType = ResultTypeNumber
	case Plus:
		if lRes.ResultType == ResultTypeDate || rRes.ResultType == ResultTypeDate {
			res.ResultType = ResultTypeDate
		} else {
			res.ResultType = ResultTypeNumber
		}
	case Minus:
		if lRes.ResultType == ResultTypeDate && rRes.ResultType != ResultTypeDate {
			res.ResultType = ResultTypeDate
		} else {
			res.ResultType = ResultTypeNumber
		}
	case And:
		res.ResultType = ResultTypeString
	case EQ, NE, GT, GE, LT, LE:
		res.ResultType = ResultTypeBool
	default:
		res.ResultType = ResultTypeString
	}
	return res
}

type UnaryOpExpr struct {
	Op OpCode
	V  ExprNode
}

func (expr *UnaryOpExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *UnaryOpExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return kind, nil
}

func (expr *UnaryOpExpr) Text() string {
	var op string
	switch expr.Op {
	case Plus:
		op = "+"
	case Minus:
		op = "-"
	}
	return op + " " + expr.V.Text()
}

func (expr *UnaryOpExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	buf.WriteString("(")
	switch expr.Op {
	case Plus:
		buf.WriteString("+")
	case Minus:
		buf.WriteString("-")
	default:
		return sqltypes.KindError, ErrNotSupported
	}
	kind, err := expr.V.Translate(info, buf)
	if err != nil {
		return kind, err
	}
	buf.WriteString(")")
	return kind, nil
}

func (expr *UnaryOpExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	kind, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	switch expr.Op {
	case Plus:
		switch kind {
		case sqltypes.KindFloat64:
			return sqltypes.KindFloat64, v, nil
		case sqltypes.KindDuration:
			return sqltypes.KindDuration, v, nil
		}
	case Minus:
		switch kind {
		case sqltypes.KindFloat64:
			value, _ := v.(float64)
			return sqltypes.KindFloat64, -value, nil
		}
	}

	err = fmt.Errorf("unexpected error")
	return sqltypes.KindError, nil, err
}

func (expr *UnaryOpExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *UnaryOpExpr) CalcResultInfo() ResultInfo {
	res := expr.V.CalcResultInfo()
	res.ResultType = ResultTypeNumber
	res.InheritedColumnData = nil
	return res
}

type PatternLikeExpr struct {
	Expr      ExprNode
	Pattern   ExprNode
	Not       bool
	MatchCase bool
	Escape    byte

	columnKey string
	tableID   string
	kind      sqltypes.Kind

	compiledPattern *sqltypes.CompiledPattern
}

func (expr *PatternLikeExpr) Text() string {
	var text string
	if expr.MatchCase {
		text = "LIKE"
	} else {
		text = "ILIKE"
	}
	if expr.Not {
		text = "NOT" + text
	}
	if expr.Escape != 0 {
		return fmt.Sprintf("%s(%s,%s,%s)", text, expr.Expr.Text(), expr.Pattern.Text(), string(expr.Escape))
	}
	return fmt.Sprintf("%s(%s,%s)", text, expr.Expr.Text(), expr.Pattern.Text())
}

func (expr *PatternLikeExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	if info.Language != "sql" {
		return sqltypes.KindError, ErrNotSupported
	}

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

func (expr *PatternLikeExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	k1, v1, err := expr.Expr.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if k1 != sqltypes.KindString {
		err := fmt.Errorf("only support strings or links with string display values for like clause: %v", expr.Text())
		return sqltypes.KindError, nil, err
	}

	k2, v2, err := expr.Pattern.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	if k2 != sqltypes.KindString {
		err := fmt.Errorf("only support string pattern for like clause: %v", expr.Text())
		return sqltypes.KindError, sqltypes.KindError, err
	}

	pattern, _ := v2.(string)
	if expr.compiledPattern == nil {
		expr.compiledPattern = sqltypes.CompilePattern(pattern, string(expr.Escape), expr.MatchCase)
	}
	var matched bool
	if len(pattern) > 0 {
		matched = expr.compiledPattern.Match(v1, expr.MatchCase)
	}

	if matched && !expr.Not || !matched && expr.Not {
		return sqltypes.KindBool, true, nil
	}
	return sqltypes.KindBool, false, nil
}

func (expr *PatternLikeExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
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
	expr.kind = column.ElmtKind
	expr.columnKey = column.Key

	columnNameExpr := &ColumnNameExpr{
		TableID: tblID,
		Name:    column.Name,
		Key:     column.Key,
	}
	key := columnNameExpr.TableID + columnNameExpr.Key
	refs[key] = columnNameExpr
	expr.Expr = columnNameExpr

	err = expr.Expr.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	err = expr.Pattern.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *PatternLikeExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if e, ok := expr.Expr.(*SQLColumnExpr); ok {
		column, err := e.findColumn(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		expr.columnKey = column.Key
		expr.kind = column.ElmtKind
	} else {
		return sqltypes.KindError, fmt.Errorf("invalid argument value in %v", expr.Text())
	}

	kind, err := expr.Expr.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindString {
		err := fmt.Errorf("only support strings or links with string display values for like clause: %v", expr.Text())
		return sqltypes.KindError, err
	}

	pattern, ok := expr.Pattern.(*ValueExpr)
	if !ok {
		err := fmt.Errorf("only support string pattern for like clause: %v", expr.Text())
		return sqltypes.KindError, err
	}
	if pattern.K != sqltypes.KindString {
		err := fmt.Errorf("only support string pattern for like clause: %v", expr.Text())
		return sqltypes.KindError, err
	}

	return sqltypes.KindBool, nil
}

func (expr *PatternLikeExpr) Walk(walker Walker) {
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
func (expr *PatternLikeExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{ResultType: ResultTypeBool,
		OperatedColumns: append(expr.Expr.CalcResultInfo().OperatedColumns, expr.Pattern.CalcResultInfo().OperatedColumns...)}
}

type ExtendedSliceExpr struct {
	Expr      ExprNode
	List      *ExprList
	Condition string

	column       *sqltypes.Column
	tableID      string
	preprocessed bool
}

func (expr *ExtendedSliceExpr) Text() string {
	var text string

	list := make([]string, 0)
	for _, l := range expr.List.List {
		list = append(list, l.Text())
	}

	switch expr.Condition {
	case "hasAnyOf":
		text = fmt.Sprintf(`HASANYOF("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))
	case "hasAllOf":
		text = fmt.Sprintf(`HASALLOF("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))
	case "hasNoneOf":
		text = fmt.Sprintf(`HASNONEOF("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))
	case "isExactly":
		text = fmt.Sprintf(`ISEXACTLY("%s",%s)`, expr.Expr.Text(), strings.Join(list, ","))
	}

	return text
}

func (expr *ExtendedSliceExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *ExtendedSliceExpr) preprocessList(elemKind sqltypes.Kind) error {
	if expr.preprocessed {
		return nil
	}
	var elemKind2 sqltypes.Kind
	switch elemKind {
	case sqltypes.KindTime:
		for _, e := range expr.List.List {
			value, ok := e.(*ValueExpr)
			if !ok {
				continue
			}
			if value.K != sqltypes.KindString {
				return fmt.Errorf("%s is not a string", value.Text())
			}
			valueStr, ok := value.V.(string)
			if !ok {
				continue
			}
			valueTime, err := utils.ParseTime(valueStr)
			if err != nil {
				return err
			}
			value.V = valueTime
			value.K = sqltypes.KindTime
		}
		elemKind2 = sqltypes.KindTime

	default:
		for _, e := range expr.List.List {
			value, ok := e.(*ValueExpr)
			if !ok {
				continue
			}
			if value.K == sqltypes.KindString {
				if expr.column == nil {
					continue
				}
				id, err := nameToID(value, expr.column)
				if err != nil {
					return err
				}
				value.V = id
			}
			elemKind2 = value.K
		}
	}

	switch elemKind2 {
	case sqltypes.KindString:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessString(expr.List.List[i], expr.List.List[j])
		})
	case sqltypes.KindFloat64, sqltypes.KindDuration:
		sort.Slice(expr.List.List, func(i, j int) bool {
			return lessFloat(expr.List.List[i], expr.List.List[j])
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
	expr.preprocessed = true
	return nil
}

func (expr *ExtendedSliceExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	if expr.column.Kind != sqltypes.KindSlice {
		return sqltypes.KindError, nil, fmt.Errorf("%s is not an array type column: %v", expr.column.Name, expr.Text())
	}
	v, err := getExprValue(expr.tableID, expr.column.Key, row, formulas)
	if err != nil {
		return expr.column.Kind, v, err
	}

	sqlSlice, ok := v.(*sqltypes.SQLSlice)
	if !ok {
		if expr.Condition == "hasNoneOf" {
			return sqltypes.KindBool, true, nil
		}
		return sqltypes.KindBool, false, nil
	}
	err = expr.preprocessList(sqlSlice.ElmtKind)
	if err != nil {
		return sqltypes.KindError, nil, err
	}

	list := expr.List.List

	switch expr.Condition {
	case "hasAnyOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row, formulas)
			ret, _ := sqlSlice.Has(v1)
			if ret {
				return sqltypes.KindBool, true, nil
			}
		}
		return sqltypes.KindBool, false, nil
	case "hasAllOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row, formulas)
			ret, _ := sqlSlice.Has(v1)
			if !ret {
				return sqltypes.KindBool, false, nil
			}
		}
		return sqltypes.KindBool, true, nil
	case "hasNoneOf":
		for _, e := range list {
			_, v1, _ := e.Eval(row, formulas)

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
		err := sortSlice(sqlSlice)
		if err != nil {
			return sqltypes.KindBool, false, nil
		}

		for i, e := range list {
			_, v1, _ := e.Eval(row, formulas)
			v2 := sqlSlice.Elements[i]
			if r, ok := v2.(*sqltypes.LinkedRow); ok {
				v2 = r.DisplayValue
			}

			if sqltypes.Compare(v1, v2) != 0 {
				return sqltypes.KindBool, false, nil
			}
		}
		return sqltypes.KindBool, true, nil
	}

	return sqltypes.KindBool, false, nil
}

func (expr *ExtendedSliceExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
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

func (expr *ExtendedSliceExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	if e, ok := expr.Expr.(*SQLColumnExpr); ok {
		column, err := e.findColumn(binding)
		if err != nil {
			return sqltypes.KindError, err
		}
		expr.column = column
	} else {
		return sqltypes.KindError, fmt.Errorf("invalid argument value in %v", expr.Text())
	}

	kind, err := expr.Expr.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}

	if kind != sqltypes.KindSlice {
		err := fmt.Errorf("type mismatch: %v", expr.Text())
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

func (expr *ExtendedSliceExpr) Walk(walker Walker) {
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

func (expr *ExtendedSliceExpr) CalcResultInfo() ResultInfo {
	info := ResultInfo{ResultType: ResultTypeBool}
	if expr.column != nil {
		info.OperatedColumns = append(info.OperatedColumns, expr.column.Key)
	}
	for _, item := range expr.List.List {
		info.OperatedColumns = append(info.OperatedColumns, item.CalcResultInfo().OperatedColumns...)
	}
	return info
}

func sortSlice(sqlSlice *sqltypes.SQLSlice) error {
	switch sqlSlice.ElmtKind {
	case sqltypes.KindString:
		sort.Slice(sqlSlice.Elements, func(i, j int) bool {
			s1, _ := sqlSlice.Elements[i].(string)
			s2, _ := sqlSlice.Elements[j].(string)
			return s1 < s2
		})
		return nil
	case sqltypes.KindFloat64, sqltypes.KindDuration:
		sort.Slice(sqlSlice.Elements, func(i, j int) bool {
			n1, _ := sqlSlice.Elements[i].(float64)
			n2, _ := sqlSlice.Elements[j].(float64)
			return n1 < n2
		})
		return nil
	case sqltypes.KindBool:
		sort.Slice(sqlSlice.Elements, func(i, j int) bool {
			b1, _ := sqlSlice.Elements[i].(bool)
			b2, _ := sqlSlice.Elements[j].(bool)
			return !b1 && b2
		})
		return nil
	case sqltypes.KindTime:
		sort.Slice(sqlSlice.Elements, func(i, j int) bool {
			t1, _ := sqltypes.GetSqltypesTime(sqlSlice.Elements[i])
			t2, _ := sqltypes.GetSqltypesTime(sqlSlice.Elements[j])
			return t1.Unix() < t2.Unix()
		})
		return nil
	}

	return fmt.Errorf("failed to sort sql slice")
}

func nameToID(value *ValueExpr, column *sqltypes.Column) (string, error) {
	name, _ := value.V.(string)

	id, err := column.OptionNameToID(name)
	if err != nil {
		return "", err
	}
	return id, nil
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

	t1, _ := sqltypes.GetSqltypesTime(v1.V)
	t2, _ := sqltypes.GetSqltypesTime(v2.V)
	return t1.Unix() < t2.Unix()
}

func convertLatitudeDecimalToDMS(oldLatitudeDecimal interface{}) string {
	v, ok := oldLatitudeDecimal.(float64)
	if !ok {
		return ""
	}
	var latitudeResult string
	if v >= 0 {
		latitudeResult = "N"
	} else {
		latitudeResult = "S"
	}
	degrees, minutes, seconds := getDecimalValues(v)
	return fmt.Sprintf("%s%s°%s'%s\"", latitudeResult, degrees, minutes, seconds)
}

func convertLongitudeDecimalToDMS(oldLongitudeDecimal interface{}) string {
	v, ok := oldLongitudeDecimal.(float64)
	if !ok {
		return ""
	}
	var longitudeResult string
	if v >= 0 {
		longitudeResult = "E"
	} else {
		longitudeResult = "W"
	}

	degrees, minutes, seconds := getDecimalValues(v)
	return fmt.Sprintf("%s%s°%s'%s\"", longitudeResult, degrees, minutes, seconds)
}

func getDecimalValues(old float64) (degrees, minutes, seconds string) {
	latitudeDecimal := decimal.NewFromFloat(old)
	mul := decimal.NewFromFloat(60)
	_degrees := latitudeDecimal.Abs().Floor()
	degrees = _degrees.String()
	minutesDecimal := latitudeDecimal.Sub(_degrees).Mul(mul).Round(8)
	minutes = minutesDecimal.Floor().String()
	seconds = minutesDecimal.Sub(minutesDecimal.Floor()).Mul(mul).Round(8).String()

	return
}

func ConvertKindOtherToStr(colType string, val, colMetadata interface{}) (string, error) {
	result := ""
	dataMap, ok := colMetadata.(map[string]interface{})
	if !ok {
		return result, errors.New("metadata does not matching kind of map")
	}

	switch colType {
	case "file":
		valMap, ok := val.(map[string]interface{})
		if !ok {
			return result, errors.New("file value format invalid")
		}
		result, _ = valMap["name"].(string)
	case "geolocation":
		valMap, ok := val.(map[string]interface{})
		if !ok {
			return result, errors.New("geolocation value format invalid")
		}
		geoFormat, _ := dataMap["geo_format"].(string)
		if geoFormat == "lng_lat" {
			var lng, lat interface{}
			if lng, ok = valMap["lng"]; !ok {
				return result, errors.New("value does not matching lng item")
			}
			if lat, ok = valMap["lat"]; !ok {
				return result, errors.New("value does not matching lat item")
			}
			lngDMS := convertLongitudeDecimalToDMS(lng)
			latDMS := convertLatitudeDecimalToDMS(lat)
			result = fmt.Sprintf("%v, %v", latDMS, lngDMS)
		} else if geoFormat == "province" {
			result, _ = valMap["province"].(string)
		} else if geoFormat == "'province_city" {
			if province, ok := valMap["province"].(string); ok {
				result = province
			}
			if city, ok := valMap["city"].(string); ok {
				result = result + city
			}
		} else if geoFormat == "province_city_district" {
			if province, ok := valMap["province"].(string); ok {
				result = province
			}
			if city, ok := valMap["city"].(string); ok {
				result = result + city
			}
			if district, ok := valMap["district"].(string); ok {
				result = result + district
			}
		} else if geoFormat == "geolocation" {
			if province, ok := valMap["province"].(string); ok {
				result = province
			}
			if city, ok := valMap["city"].(string); ok {
				result = result + city
			}
			if district, ok := valMap["district"].(string); ok {
				result = result + district
			}
			if detail, ok := valMap["detail"].(string); ok {
				result = result + detail
			}
		} else if geoFormat == "country_region" {
			result, _ = valMap["country_region"].(string)
		}
	}
	return result, nil
}

func ConvertSelectToScalar(kind sqltypes.Kind, value interface{}, IDNameMap map[string]sqltypes.OptionItem) (string, error) {
	result := ""
	var err error
	if value == nil {
		return result, nil
	}
	if kind == sqltypes.KindSlice {
		s, ok := value.(*sqltypes.SQLSlice)
		if !ok {
			return result, errors.New("value does not matching kind of SQLSlice")
		}
		result, err = convertSelectSliceToStr(s, IDNameMap)
		if err != nil {
			return result, err
		}
	} else {
		s, ok := value.(string)
		if !ok {
			return result, errors.New("value does not matching kind of string")
		}
		item, ok := IDNameMap[s]
		if !ok {
			// This is usually due to a select-column being referenced by multiple layers of formulas.
			// It has been converted to name, and we directly return its original value.
			return s, nil
		}
		result = item.Name
	}
	return result, nil
}

func convertSliceToScalar(typ string, s *sqltypes.SQLSlice) (sqltypes.Kind, interface{}) {

	if typ == "float64" || typ == "float32" || typ == "int64" || typ == "datetime" || typ == "duration" || typ == "rate" {
		kind, val := getDisplayValue(s)
		return kind, val
	}

	result := make([]string, 0, len(s.Elements))
	for _, elem := range s.Elements {
		row, ok := elem.(*sqltypes.LinkedRow)
		var str string
		var err error
		if ok {
			str, err = convertString(row.DisplayValue)
		} else {
			str, err = convertString(elem)
		}
		if err != nil {
			return sqltypes.KindError, nil
		}
		result = append(result, str)
	}
	return sqltypes.KindString, strings.Join(result, ", ")
}

func convertSelectSliceToStr(val *sqltypes.SQLSlice, IDNameMap map[string]sqltypes.OptionItem) (string, error) {
	result := make([]string, 0, len(val.Elements))
	resultCheck := make(map[string]struct{})

	slice := copySortedSelect(val, IDNameMap)
	for _, elem := range slice.Elements {
		if linkedRow, ok := elem.(*sqltypes.LinkedRow); ok {
			elem = linkedRow.DisplayValue
		}

		elemStr, ok := elem.(string)
		if !ok {
			return "", errors.New("element does not matching kind of string")
		}

		if _, ok := resultCheck[elemStr]; ok {
			continue
		} else {
			resultCheck[elemStr] = struct{}{}
		}

		item, ok := IDNameMap[elemStr]
		if !ok {
			return "", fmt.Errorf("%s does not existed in options map", elemStr)
		}
		result = append(result, item.Name)
	}
	return strings.Join(result, ", "), nil
}

// copySortedSelect
// We don't modify the original SQLSlice directly,
// this is to ensure that the results in SQL Select are not affected.
// This sorting rule currently only applies when converting multiple-selects to text in formula.
func copySortedSelect(x *sqltypes.SQLSlice, mp map[string]sqltypes.OptionItem) *sqltypes.SQLSlice {
	if x == nil || len(x.Elements) <= 1 {
		return x
	}
	res := sqltypes.NewSQLSlice(x.ElmtKind)
	res.Elements = make([]interface{}, len(x.Elements))
	res.DisplayValKind = x.DisplayValKind
	copy(res.Elements, x.Elements)

	sort.Slice(res.Elements, func(i, j int) bool {
		id1, _ := res.Elements[i].(string)
		id2, _ := res.Elements[j].(string)
		return mp[id1].Order < mp[id2].Order
	})

	return res
}

func getExprValue(tableID, columnKey string, row sqltypes.SQLRow, formulas map[string]*FormulaNode) (interface{}, error) {
	key := tableID + columnKey
	node, exist := formulas[key]
	if !exist {
		value := row.Get(columnKey)
		return value, nil
	}

	exist = row.Exist(columnKey)
	if exist {
		value := row.Get(columnKey)
		err, ok := value.(error)
		if ok {
			return nil, err
		}
		return value, nil
	}

	_, v, err := node.Formula.Eval(row, formulas)
	if err != nil {
		row.Set(columnKey, err)
		return nil, err
	}

	row.Set(columnKey, v)
	return v, nil
}

type CastExpr struct {
	Expr Translator
	Type string
	Kind sqltypes.Kind
}

func CastToBoolean(t Translator) *CastExpr {
	return &CastExpr{Expr: t, Type: "BOOLEAN", Kind: sqltypes.KindBool}
}

func CastToInteger(t Translator) *CastExpr {
	return &CastExpr{Expr: t, Type: "INTEGER", Kind: sqltypes.KindFloat64}
}

func CastToDouble(t Translator) *CastExpr {
	return &CastExpr{Expr: t, Type: "DOUBLE", Kind: sqltypes.KindFloat64}
}

func CastToVarchar(t Translator) *CastExpr {
	return &CastExpr{Expr: t, Type: "VARCHAR", Kind: sqltypes.KindString}
}

func CastToTimestamp(t Translator) *CastExpr {
	return &CastExpr{Expr: t, Type: "TIMESTAMPTZ", Kind: sqltypes.KindTime}
}

func (expr *CastExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	var b bytes.Buffer
	kind, err := expr.Expr.Translate(info, &b)
	if err != nil {
		return kind, err
	}

	// Casting can be skipped if the kind matches requirement.
	switch {
	case kind == sqltypes.KindString && expr.Type == "VARCHAR":
		fallthrough
	case kind == sqltypes.KindFloat64 && expr.Type == "DOUBLE":
		fallthrough
	case kind == sqltypes.KindDuration && expr.Type == "INTEGER":
		fallthrough
	case kind == sqltypes.KindDuration && expr.Type == "DOUBLE":
		fallthrough
	case kind == sqltypes.KindBool && expr.Type == "BOOLEAN":
		b.WriteTo(buf)
		return expr.Kind, nil
	}

	buf.WriteString("TRY_CAST(")
	b.WriteTo(buf)
	buf.WriteString(" AS ")
	buf.WriteString(expr.Type)
	buf.WriteString(")")
	return expr.Kind, nil
}

type TranslatorExpr struct {
	Fn func(*TranslationInfo, *bytes.Buffer) (sqltypes.Kind, error)
}

func Tr(name string, args ...Translator) *TranslatorExpr {
	return &TranslatorExpr{Fn: func(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
		var result sqltypes.Kind
		buf.WriteString(name + "(")
		for i, arg := range args {
			if i > 0 {
				buf.WriteString(", ")
			}
			kind, err := arg.Translate(info, buf)
			if err != nil {
				return kind, err
			}
			result = kind
		}
		buf.WriteString(")")
		return result, nil
	}}
}

func TrStr(kind sqltypes.Kind, str string) *TranslatorExpr {
	return &TranslatorExpr{Fn: func(i *TranslationInfo, b *bytes.Buffer) (sqltypes.Kind, error) {
		b.WriteString(str)
		return kind, nil
	}}
}

func TrFunc(fn func(*TranslationInfo, *bytes.Buffer) (sqltypes.Kind, error)) *TranslatorExpr {
	return &TranslatorExpr{Fn: fn}
}

func (expr *TranslatorExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return expr.Fn(info, buf)
}
