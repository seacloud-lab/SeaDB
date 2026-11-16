package optimizer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/engine/formula"
	formulaAST "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrCheckFailure = CheckError{}
)

type queryContext struct {
	// tblRefs is a map from table name alias to real table name.
	tblRefs map[string]*ast.TableNameRef
	// tblCols is the map of the sql column information of all referenced tables.
	tblCols map[string]sqltypes.Columns
	// fieldAlias maps alias names to the checking information for select field
	// alias used in the query.
	fieldAlias map[string]ast.AliasInfo
	// aggFuncList is a list of aggregate function.
	aggFuncList []ast.AggFuncNode
	// groupMap contains group by expressions.
	groupMap map[string]int
	// RefColumns contains all referenced column keys by query
	RefColumns map[string][]string
	// FilterColumns contains all referenced column keys by where
	FilterColumns map[string][]string

	// ReusedColumns records columns that are accessed multiple times.
	ReusedColumns map[string]map[string]int

	ctx context.Context

	// The following fields are used only with single-table queries.
	// TableName and kvTable refer to the table used in the query.
	// They are effective only for single table queries.
	TableName string
	// tx and kvTable are filled in planner.
	tx      kv.Txn
	kvBase  *bm.Base
	kvTable *bm.Table

	// The following fields are used for multi-table join queries.
	bases  *Bases
	txById map[string]kv.Txn

	tableJoinIndex map[string]int

	// joinConditions is a list of join conditions extracted from where clause.
	// Invalid join conditions are excluded, for example, both join columns are
	// not indexed. (see checkJoinColumn() method)
	joinConditions []JoinCondition

	// selectList equals to the stmt.Fields.Fields, but with asterisk fields
	// expanded.
	selectList []*ast.SelectField

	// projections contains the information for SelectOp to map the result
	// values from select list to metadata list.
	projections []*plan.Projection

	// metadata is the returned columns' metadata.
	metadata *sqltypes.OutputMetadata

	// skipLimit if true, we don't set default row limit and don't limit the results count.
	// Currently only available for creating links by join.
	skipLimit bool

	planCacheItem PlanCacheItem

	// autoLinks maps MakeTableKey(baseID, tableName) to the distinct JOIN
	// tasks needed by that source table. Each task merges its referenced auto-link
	// output and link-formula columns; aliases of the same table share this entry.
	autoLinks map[string][]*plan.PreparedAutoLink
}

// JoinCondition stores conditions like "table1.column1 = table2.column2" or "table1.column1 in table2.list_column"
type JoinCondition struct {
	Base1ID     string
	Table1ID    string
	Table1Name  string
	Column1Key  string
	Column1Name string
	Base2ID     string
	Table2ID    string
	Table2Name  string
	Column2Key  string
	Column2Name string
	// When the join condition is specified using an IN expression, ListColumnKey represents the column key of the list column.
	ListColumnKey string

	Expr   ast.ExprNode
	OpType plan.JoinOpType
}

func (c *JoinCondition) SwapT1T2() {
	c.Base1ID, c.Base2ID = c.Base2ID, c.Base1ID
	c.Table1ID, c.Table2ID = c.Table2ID, c.Table1ID
	c.Table1Name, c.Table2Name = c.Table2Name, c.Table1Name
	c.Column1Key, c.Column2Key = c.Column2Key, c.Column1Key
	c.Column1Name, c.Column2Name = c.Column2Name, c.Column1Name
}

type CheckError struct {
	err error
}

// NewCheckError marks an input validation error.
func NewCheckError(err error) CheckError {
	return CheckError{err: err}
}

func (err CheckError) Error() string {
	return err.err.Error()
}

func (err CheckError) Is(target error) bool {
	_, ok := target.(CheckError)
	return ok
}

func NewQueryContext(ctx context.Context, bases *Bases) *queryContext {
	qc := &queryContext{
		ctx:            ctx,
		tblRefs:        make(map[string]*ast.TableNameRef),
		tblCols:        make(map[string]sqltypes.Columns),
		fieldAlias:     make(map[string]ast.AliasInfo),
		groupMap:       make(map[string]int),
		RefColumns:     make(map[string][]string),
		FilterColumns:  make(map[string][]string),
		ReusedColumns:  make(map[string]map[string]int),
		txById:         make(map[string]kv.Txn),
		tableJoinIndex: make(map[string]int),
		metadata:       new(sqltypes.OutputMetadata),
	}

	qc.bases = bases
	for _, base := range bases.KV {
		qc.kvBase = base
		break
	}

	return qc
}

func CheckRefBaseList(node ast.Node, accessIDs []string) (map[string]struct{}, error) {
	idMap := make(map[string]struct{})
	for _, id := range accessIDs {
		idMap[id] = struct{}{}
	}

	switch x := node.(type) {
	case *ast.SelectStmt:
		if x.From == nil {
			return idMap, nil
		}
		for _, ref := range x.From.Refs.List {
			err := walkTableRefs(ref, func(x *ast.TableRef) error {
				baseID := x.Name.Schema
				if baseID == "" {
					return nil
				}
				if _, ok := idMap[baseID]; !ok {
					return fmt.Errorf("inaccessible base %s", baseID)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	case *ast.ExplainStmt:
		if x.Select.From == nil {
			return idMap, nil
		}
		for _, ref := range x.Select.From.Refs.List {
			err := walkTableRefs(ref, func(x *ast.TableRef) error {
				baseID := x.Name.Schema
				if baseID == "" {
					return nil
				}
				if _, ok := idMap[baseID]; !ok {
					return fmt.Errorf("inaccessible base %s", baseID)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	default:
		err := fmt.Errorf("unsupported statement %T", node)
		return nil, err
	}

	return idMap, nil
}

// CheckSelectStmt does the semantic check for a select statement.
func CheckSelectStmt(qc *queryContext, stmt *ast.SelectStmt, params []any, flags Flags) error {
	if err := bindSelectParams(stmt, params); err != nil {
		return err
	}

	err := checkSQLFrom(qc, stmt.From)
	if err != nil {
		return err
	}

	user, _ := qc.ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if user != nil {
		for _, ref := range qc.tblRefs {
			if !user.CanReadTableData(ref.Name) {
				return ErrTablePermissionDenied
			}
		}
	}

	err = checkSQLSelectList(qc, stmt, flags.ConvertKeys, flags.ConvertDate)
	if err != nil {
		return err
	}
	if stmt.Where != nil {
		_, _, err = checkExpr(qc, stmt.Where, nil)
		if err != nil {
			return err
		}
	}
	err = checkSQLGroup(qc, stmt.Fields.Fields, stmt.From, stmt.GroupBy)
	if err != nil {
		return err
	}
	err = checkSQLHaving(qc, stmt.Having)
	if err != nil {
		return err
	}
	err = checkSQLOrder(qc, stmt.OrderBy)
	if err != nil {
		return err
	}
	if stmt.Limit == nil {
		stmt.Limit = &ast.Limit{
			Count: int64(SQLConfig.DefaultResultRows),
		}
	}
	if !qc.skipLimit {
		err = checkSQLLimit(stmt.Limit)
		if err != nil {
			return err
		}
	} else {
		stmt.Limit.Skip = true
	}

	err = extractRefColumns(qc, stmt)
	if err != nil {
		return err
	}

	if err := prepareAutoLinks(qc, user); err != nil {
		return err
	}

	err = extractAndCheckJoinConditions(qc, stmt)
	if err != nil {
		return err
	}

	err = extractInnerJoinConditions(qc, stmt)
	if err != nil {
		return err
	}

	err = checkCachedPlan(qc, stmt, params, flags)
	if err != nil {
		return err
	}

	return nil
}

func bindSelectParams(stmt *ast.SelectStmt, params []any) error {
	// Formulas have to be parsed before filling params.
	if err := parseFormulasInSelectStmt(stmt); err != nil {
		return err
	}
	return fillParamsInSelectStmt(stmt, params)
}

func parseFormulasInSelectStmt(stmt *ast.SelectStmt) error {
	for _, field := range stmt.Fields.Fields {
		if err := parseFormulas(field.Expr); err != nil {
			return err
		}
	}
	if err := parseFormulas(stmt.Where); err != nil {
		return err
	}
	if stmt.GroupBy != nil {
		for _, item := range stmt.GroupBy.Items.List {
			if err := parseFormulas(item.Expr); err != nil {
				return err
			}
		}
	}
	if stmt.Having != nil {
		if err := parseFormulas(stmt.Having.Expr); err != nil {
			return err
		}
	}
	if stmt.OrderBy != nil {
		for _, item := range stmt.OrderBy.Items.List {
			if err := parseFormulas(item.Expr); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseFormulas(root ast.ExprNode) error {
	if root == nil {
		return nil
	}
	var err error
	root.Walk(func(node formulaAST.Walkable) bool {
		if err != nil {
			return false
		}
		if expr, ok := node.(*ast.FormulaExpr); ok {
			err = expr.Parse()
			return false
		}
		return true
	})
	return err
}

func fillParamsInSelectStmt(stmt *ast.SelectStmt, params []interface{}) error {
	var err error
	for _, field := range stmt.Fields.Fields {
		if params, err = fillParams(field.Expr, params); err != nil {
			return err
		}
	}
	if stmt.From != nil {
		for _, ref := range stmt.From.Refs.List {
			err = walkJoinTables(ref, func(node *ast.JoinTable) error {
				if params, err = fillParams(node.On, params); err != nil {
					return err
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
	}
	if params, err = fillParams(stmt.Where, params); err != nil {
		return err
	}
	if stmt.GroupBy != nil {
		for _, item := range stmt.GroupBy.Items.List {
			if params, err = fillParams(item.Expr, params); err != nil {
				return err
			}
		}
	}
	if stmt.Having != nil {
		if params, err = fillParams(stmt.Having.Expr, params); err != nil {
			return err
		}
	}
	if stmt.OrderBy != nil {
		for _, item := range stmt.OrderBy.Items.List {
			if params, err = fillParams(item.Expr, params); err != nil {
				return err
			}
		}
	}
	if len(params) > 0 {
		return fmt.Errorf("too many parameters")
	}
	return nil
}

func fillParams(root ast.ExprNode, params []interface{}) ([]interface{}, error) {
	if root == nil {
		return params, nil
	}
	var err error
	root.Walk(func(node formulaAST.Walkable) bool {
		if err != nil {
			return false
		}
		switch x := node.(type) {
		case *ast.ValueExpr:
			if !x.Paramed {
				return true
			}
			if len(params) == 0 {
				err = fmt.Errorf("not enough parameters")
				return false
			}

			x.K, x.V, err = parameterKind(params[0])
			if err != nil {
				return false
			}
			params = params[1:]

		case *formulaAST.ValueExpr:
			if !x.Paramed {
				return true
			}
			if len(params) == 0 {
				err = fmt.Errorf("not enough parameters")
				return false
			}

			x.K, x.V, err = parameterKind(params[0])
			if err != nil {
				return false
			}
			params = params[1:]
		}
		return true
	})
	return params, err
}

func parameterKind(val interface{}) (sqltypes.Kind, interface{}, error) {
	switch x := val.(type) {
	case nil:
		return sqltypes.KindNULL, x, nil
	case bool:
		return sqltypes.KindBool, x, nil
	case float64:
		return sqltypes.KindFloat64, x, nil
	case float32:
		return sqltypes.KindFloat32, x, nil
	case int64:
		return sqltypes.KindInt, x, nil
	case string:
		return sqltypes.KindString, x, nil
	case []interface{}:
		var strs []string
		for _, v := range x {
			s, ok := v.(string)
			if !ok {
				return sqltypes.KindError, nil, fmt.Errorf("invalid parameter type: %T", val)
			}
			strs = append(strs, s)
		}
		return sqltypes.KindSlice, strs, nil
	}
	return sqltypes.KindError, nil, fmt.Errorf("invalid parameter type: %T", val)
}

func checkSQLFrom(qc *queryContext, from *ast.TableRefsClause) error {
	if from == nil {
		return nil
	}

	var err error
	joinIndex := 0
	for _, ref := range from.Refs.List {
		err = walkTableRefs(ref, func(x *ast.TableRef) error {
			return checkTableRef(qc, x, &joinIndex)
		})
		if err != nil {
			return err
		}
	}

	for _, ref := range from.Refs.List {
		_, _, err := checkJoinOnExpr(qc, ref)
		if err != nil {
			return err
		}
	}

	return nil
}

func checkTableRef(qc *queryContext, ref *ast.TableRef, joinIndex *int) error {
	var err error
	baseID := ref.Name.Schema
	if baseID == "" {
		baseID, err = tableInBase(ref.Name.Name, qc.bases)
		if err != nil {
			return err
		}
		// set the schema to the baseID
		ref.Name.Schema = baseID
	}
	kvBase := qc.bases.KV[baseID]
	if kvBase == nil {
		return fmt.Errorf("no such base: %s", baseID)
	}
	name := ref.Name.Name
	table, err := kvBase.GetTableByName(name, false, qc.tx)
	if err != nil {
		return fmt.Errorf("no such table: %s: %w", name, err)
	}

	if *joinIndex == 0 {
		qc.kvTable = table
		qc.TableName = name
	}

	qc.tableJoinIndex[MakeTableKey(baseID, table.Id)] = *joinIndex
	(*joinIndex)++

	columns, err := resolveAutoLinkColumnKinds(table)
	if err != nil {
		return err
	}
	qc.tblCols[MakeTableKey(baseID, name)] = columns
	if ref.AsName != "" {
		qc.tblRefs[ref.AsName] = &ast.TableNameRef{
			BaseID: baseID, ID: table.Id, Name: table.Name,
		}
	} else {
		qc.tblRefs[MakeTableKey(baseID, name)] = &ast.TableNameRef{
			BaseID: baseID, ID: table.Id, Name: table.Name,
		}
	}

	return nil
}

func resolveAutoLinkColumnKinds(table *bm.Table) (sqltypes.Columns, error) {
	initFormulaColumns(table)

	visited := make(map[string]struct{})
	visited[table.Id] = struct{}{}
	// Link targets may be formulas even when the target table is absent from
	// SQL FROM. Resolve their types before resolving source link metadata.
	for _, column := range table.Columns {
		if column.Type != "auto-link" {
			continue
		}
		id := column.DataString("other_table_id")

		if _, ok := visited[id]; ok {
			continue
		}
		visited[id] = struct{}{}

		target, err := table.Base.GetTableByID(id, false, nil)
		if err != nil {
			continue
		}
		initFormulaColumns(target)
	}

	table.InitLinkColumns()
	return table.ColumnsByName, nil
}

var ErrInvalidFormula = errors.New("invalid formula")

// ValidateFormulaColumn validates a formula column before the create/update API
// persists it. It initializes existing virtual-column metadata, checks the
// expression, and rejects direct or indirect references to auto-link/link-formula.
func ValidateFormulaColumn(table *bm.Table, column *sqltypes.Column) error {
	formulaStr := column.DataString("formula")
	if strings.TrimSpace(formulaStr) == "" {
		return fmt.Errorf("%w: formula must be a non-empty string", ErrInvalidFormula)
	}

	expr, err := formulaAST.Parse(formulaStr)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormula, err)
	}

	if _, err := resolveAutoLinkColumnKinds(table); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormula, err)
	}

	refs := make(map[string]*formulaAST.ColumnNameExpr)
	if err := expr.Check(table.Id, table.Base, refs); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFormula, err)
	}

	info := expr.CalcResultInfo()
	if info.ResultType == "" {
		return fmt.Errorf("%w: cannot calculate result type for %s", ErrInvalidFormula, column.Name)
	}

	depKeys := make(map[string]struct{})
	for _, ref := range refs {
		depKeys[ref.Key] = struct{}{}
	}
	for _, key := range info.OperatedColumns {
		depKeys[key] = struct{}{}
	}

	for key := range depKeys {
		depCol := table.ColumnsByKey[key]
		if depCol.Type == "auto-link" || depCol.Type == "link-formula" {
			return fmt.Errorf("%w: formula cannot reference %s column %s", ErrInvalidFormula, depCol.Type, depCol.Name)
		}

		if depCol.LinkResolveError != nil {
			return fmt.Errorf("%w: %v", ErrInvalidFormula, depCol.LinkResolveError)
		}
	}

	return nil
}

func initFormulaColumns(table *bm.Table) {
	visited := make(map[string]bool)
	for _, column := range table.Columns {
		if column.Type == "formula" {
			column.LinkResolveError = nil
		}
	}

	for _, column := range table.Columns {
		if column.Type == "formula" {
			column.LinkResolveError = resolveFormulaColumn(table, column, visited)
		}
	}
}

// resolveFormulaColumn recursively checks an existing formula and fills its
// result kind, inherited column data and operated_columns in the table cache.
// visited marks columns already entered during this initialization, preventing
// repeated checks and infinite recursion; cycle detection belongs to Calculator.
// Dependency errors are cached in LinkResolveError.
func resolveFormulaColumn(table *bm.Table, column *sqltypes.Column, visited map[string]bool) (err error) {
	if column.Type != "formula" || visited[column.Key] {
		return column.LinkResolveError
	}

	visited[column.Key] = true
	defer func() {
		column.LinkResolveError = err
	}()

	formulaStr := column.DataString("formula")
	if strings.TrimSpace(formulaStr) == "" {
		return errors.New("formula must be a non-empty string")
	}

	expr, err := formulaAST.Parse(formulaStr)
	if err != nil {
		return err
	}

	refs := make(map[string]*formulaAST.ColumnNameExpr)
	if err := expr.Check(table.Id, table.Base, refs); err != nil {
		return err
	}

	info := expr.CalcResultInfo()
	if info.ResultType == "" {
		return fmt.Errorf("cannot calculate result type for %s", column.Name)
	}

	depKeys := make(map[string]struct{})
	for _, ref := range refs {
		depKeys[ref.Key] = struct{}{}
	}
	for _, key := range info.OperatedColumns {
		depKeys[key] = struct{}{}
	}

	for key := range depKeys {
		depCol := table.ColumnsByKey[key]
		if depCol == nil {
			return fmt.Errorf("no such column %s", key)
		}
		if depCol.Type == "auto-link" || depCol.Type == "link-formula" {
			return fmt.Errorf("formula cannot reference %s column %s", depCol.Type, depCol.Name)
		}
		if err := resolveFormulaColumn(table, depCol, visited); err != nil {
			return err
		}
	}

	// ResultInfo reads the updated dependency metadata. The calculator parses
	// and checks its own expressions after all column types are resolved.
	info = expr.CalcResultInfo()
	column.Kind = sqltypes.ResultTypeToKind(string(info.ResultType))
	column.ElmtKind = column.Kind

	data, _ := column.Data.(map[string]any)
	data = maps.Clone(data)
	if data == nil {
		data = make(map[string]any)
	}

	dependencies := make([]string, 0, len(depKeys))
	for key := range depKeys {
		dependencies = append(dependencies, key)
	}

	maps.Copy(data, info.InheritedColumnData)
	data["formula"] = formulaStr
	data["result_type"] = string(info.ResultType)
	data["operated_columns"] = dependencies
	column.Data = data

	return nil
}

func tableInBase(name string, bases *Bases) (string, error) {
	found := false
	baseID := ""
	for _, base := range bases.KV {
		_, err := base.GetTableByName(name, false, nil)
		if err != nil {
			continue
		}
		if found {
			return "", fmt.Errorf("table %s is ambiguous", name)
		}
		found = true
		baseID = base.ID
	}
	if !found {
		return "", fmt.Errorf("no such table: %s", name)
	}
	return baseID, nil
}

func checkJoinOnExpr(qc *queryContext, rs ast.ResultSet) ([]string, []string, error) {
	if rs == nil {
		return nil, nil, nil
	}
	switch x := rs.(type) {
	case *ast.JoinTable:
		leftTableNames, leftColNames, err := checkJoinOnExpr(qc, x.Left)
		if err != nil {
			return nil, nil, err
		}
		rightTableNames, rightColNames, err := checkJoinOnExpr(qc, x.Right)
		if err != nil {
			return nil, nil, err
		}

		tableNames := append(leftTableNames, rightTableNames...)
		colNames := append(leftColNames, rightColNames...)

		// Columns referenced in the LEFT JOIN ON clause only appear in the tables on either side of the join.
		tblRefs := make(map[string]*ast.TableNameRef)
		tblCols := make(map[string]sqltypes.Columns)
		for _, tblName := range tableNames {
			tblRefs[tblName] = qc.tblRefs[tblName]
		}
		for _, colName := range colNames {
			tblCols[colName] = qc.tblCols[colName]
		}
		_, _, err = x.On.Check(tblRefs, tblCols, nil)
		if err != nil {
			return nil, nil, err
		}
		return tableNames, colNames, nil
	case *ast.TableRef:
		var tableName string
		baseID := x.Name.Schema
		name := x.Name.Name
		colName := MakeTableKey(baseID, name)
		if x.AsName != "" {
			tableName = x.AsName
		} else {
			tableName = MakeTableKey(baseID, name)
		}
		return []string{tableName}, []string{colName}, nil
	}
	return nil, nil, nil
}

func checkSQLSelectList(qc *queryContext, stmt *ast.SelectStmt, convertKeys, convertDate bool) error {
	var err error
	qc.selectList, err = expandAsteriskField(qc, stmt)
	if err != nil {
		return fmt.Errorf("failed to expand asterisk field: %v", err)
	}

	for i, field := range qc.selectList {
		kind, eKind, err := checkExpr(qc, field.Expr, nil)
		if err != nil {
			return err
		}

		isJoin := isJoinStmt(stmt)
		qc.metadata.IsJoinStmt = isJoin

		column := produceOutputColumn(qc, i, field, kind, eKind, isJoin, convertKeys)
		qc.metadata.Columns = append(qc.metadata.Columns, column)

		projection := produceProjection(qc, i, field.Expr, convertKeys, convertDate)
		qc.projections = append(qc.projections, projection)
	}

	return nil
}

func isJoinStmt(stmt *ast.SelectStmt) bool {
	if stmt.From == nil {
		return false
	}

	if len(stmt.From.Refs.List) > 1 {
		return true
	}

	for _, ref := range stmt.From.Refs.List {
		if _, ok := ref.(*ast.JoinTable); ok {
			return true
		}
	}

	return false

}

func expandAsteriskField(qc *queryContext, stmt *ast.SelectStmt) ([]*ast.SelectField, error) {
	var fields []*ast.SelectField

	for _, field := range stmt.Fields.Fields {
		if field.WildCard == nil {
			fields = append(fields, field)
			continue
		}

		var baseIDs []string
		var tableNames []string
		hasSchema := false
		if field.WildCard.BaseID != "" {
			hasSchema = true
			baseIDs = append(baseIDs, field.WildCard.BaseID)
			tableNames = append(tableNames, field.WildCard.Table)
		} else if field.WildCard.Table != "" {
			baseIDs = append(baseIDs, qc.kvBase.ID)
			tableName := field.WildCard.Table
			tblRef := qc.tblRefs[MakeTableKey(qc.kvBase.ID, tableName)]
			if tblRef == nil {
				// check alias of table name
				tblRef = qc.tblRefs[tableName]
			}
			if tblRef == nil {
				return nil, fmt.Errorf("unknown table %s", tableName)
			}
			tableNames = append(tableNames, tblRef.Name)
		} else if stmt.From == nil || len(stmt.From.Refs.List) == 0 {
			return nil, fmt.Errorf("no tables used for asterisk field")
		} else {
			for _, ref := range stmt.From.Refs.List {
				walkTableRefs(ref, func(x *ast.TableRef) error {
					baseID := x.Name.Schema
					baseIDs = append(baseIDs, baseID)
					tableNames = append(tableNames, x.Name.Name)
					return nil
				})
			}
		}

		for i, name := range tableNames {
			baseID := baseIDs[i]
			kvBase := qc.bases.KV[baseID]
			if kvBase == nil {
				return nil, fmt.Errorf("unknown base %s", baseID)
			}
			table, err := kvBase.GetTableByName(name, false, qc.tx)
			if err != nil {
				return nil, fmt.Errorf("unknown table %s: %w", name, err)
			}

			// There is no need to set baseID when there is no schema, baseID will be set during Check.
			if !hasSchema {
				baseID = ""
			}
			for _, column := range table.Columns {
				expr := &ast.ColumnNameExpr{
					Name:   column.Name,
					Table:  name,
					BaseID: baseID,
				}
				fields = append(fields, &ast.SelectField{Expr: expr})
			}
		}
	}

	return fields, nil
}

func produceOutputColumn(qc *queryContext, index int, field *ast.SelectField, kind, eKind sqltypes.Kind, isJoinStmt, convertKeys bool) sqltypes.OutputColumn {
	var output sqltypes.OutputColumn

	if cname, ok := field.Expr.(*ast.ColumnNameExpr); ok {
		if kvBase, ok := qc.bases.KV[cname.BaseID]; ok {
			if table, err := kvBase.GetTableByID(cname.TableID, false, qc.tx); err == nil {
				if column := table.ColumnsByKey[cname.Key]; column != nil {
					output.Key = column.Key
					output.Name = column.Name
					output.Type = column.Type
					output.Data = column.Data
					output.TableID = table.Id
					output.TableName = table.Name
					output.BaseID = cname.BaseID
				}
			}
		}
	} else {
		output.Key = field.Expr.Text()
		output.Name = field.Expr.Text()
		output.Type = sqltypes.KindToSeaTableType(kind)
	}

	if afunc, ok := field.Expr.(ast.AggFuncNode); ok {
		output.Data = getColumnDataFromAggFunc(qc, afunc)
	}

	if field.AsName != "" {
		// For simple column labeling (e.g. SELECT a AS b), we preserve the
		// column key in the metadata. Otherwise, we use the AsName
		if _, ok := field.Expr.(*ast.ColumnNameExpr); !ok {
			output.Key = field.AsName
		}
		output.Name = field.AsName
		qc.fieldAlias[field.AsName] = ast.AliasInfo{
			Kind: kind, ElmtKind: eKind, AliasedExpr: field.Expr,
		}
	}

	if isJoinStmt {
		if convertKeys && output.TableName == "" {
			output.ID = output.Name
		} else if convertKeys {
			output.ID = fmt.Sprintf("%s.%s", output.TableName, output.Name)
		} else {
			output.ID = fmt.Sprintf("%04d", index)
		}
	} else if convertKeys {
		output.ID = output.Name
	} else {
		output.ID = output.Key
	}

	return output
}

func produceProjection(qc *queryContext, index int, expr ast.ExprNode, convertKeys, convertDate bool) *plan.Projection {
	var projection plan.Projection

	data, _ := sonic.Marshal(qc.metadata.Columns[index].ID)
	projection.Key = string(data)

	cname, ok := expr.(*ast.ColumnNameExpr)
	if !ok {
		projection.ColumnKey = expr.Text()
		return &projection
	}

	projection.BaseID = cname.BaseID
	projection.TableID = cname.TableID
	projection.ColumnKey = cname.Key
	projection.JoinIndex = qc.tableJoinIndex[MakeTableKey(cname.BaseID, cname.TableID)]

	if cname.Table == "" {
		return &projection
	}

	table, err := qc.bases.KV[cname.BaseID].GetTableByID(cname.TableID, false, qc.tx)
	if err != nil {
		return &projection
	}
	column := table.ColumnsByKey[cname.Key]
	if column == nil {
		return &projection
	}

	if convertKeys {
		realType, data := column.RealColumnTypeAndData()
		if realType == "single-select" || realType == "multiple-select" {
			projection.IDToNames = sqltypes.OptionIDNameMapFromData(data)
		}
	}

	if convertDate {
		formatStr := column.GetTimeFormat()
		if column.Type == "date" {
			projection.TimeFormat = getISODateFormat(formatStr)
		} else {
			projection.TimeFormat = formatStr
		}
	}

	if column.Type == "multiple-select" {
		projection.IsMultiSelect = true
	}

	return &projection
}

func getISODateFormat(format interface{}) string {
	formatStr := ""
	switch format {
	case "YYYY-MM-DD HH:mm":
		formatStr = "2006-01-02 15:04"
	case "YYYY-MM-DD":
		formatStr = "2006-01-02"
	case "M/D/YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "M/D/YYYY":
		formatStr = "2006-01-02"
	case "DD/MM/YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "DD/MM/YYYY":
		formatStr = "2006-01-02"
	case "DD.MM.YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "DD.MM.YYYY":
		formatStr = "2006-01-02"
	default:
		formatStr = "2006-01-02"
	}
	return formatStr
}

func checkExpr(qc *queryContext, expr ast.ExprNode, alias map[string]ast.AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	kind, elmtKind, err := expr.Check(qc.tblRefs, qc.tblCols, alias)
	if err != nil {
		return sqltypes.KindError, sqltypes.KindError, err
	}
	return kind, elmtKind, nil
}

func getColumnDataFromAggFunc(qc *queryContext, node ast.AggFuncNode) interface{} {
	var subNode ast.ExprNode
	switch x := node.(type) {
	case *ast.AggMaxFuncExpr:
		subNode = x.Expr
	case *ast.AggMinFuncExpr:
		subNode = x.Expr
	case *ast.AggSumFuncExpr:
		subNode = x.Expr
	case *ast.AggAvgFuncExpr:
		subNode = x.Expr
	}
	cname, ok := subNode.(*ast.ColumnNameExpr)
	if !ok {
		return nil
	}
	table, err := qc.bases.KV[cname.BaseID].GetTableByID(cname.TableID, false, qc.tx)
	if err != nil {
		return nil
	}
	column := table.ColumnsByKey[cname.Key]
	if column == nil {
		return nil
	}
	_, data := column.RealColumnTypeAndData()
	return data
}

func checkSQLGroup(qc *queryContext, fields []*ast.SelectField, from *ast.TableRefsClause, groupBy *ast.GroupByClause) error {
	if groupBy == nil {
		var hasNormalColumns bool
		for _, field := range fields {
			if expr, ok := field.Expr.(ast.AggFuncNode); ok {
				qc.aggFuncList = append(qc.aggFuncList, expr)
			} else {
				hasNormalColumns = true
			}
		}
		if qc.aggFuncList != nil && hasNormalColumns {
			return fmt.Errorf("columns and aggregate functions cannot be mixed if group by is not specified")
		}
		if qc.aggFuncList != nil && from == nil {
			return fmt.Errorf("aggregate functions require the FROM clause")
		}
		return nil
	}

	var colNameNum int
	for _, field := range fields {
		if field.WildCard != nil {
			continue
		}
		if _, ok := field.Expr.(ast.AggFuncNode); !ok {
			colNameNum++
		}
	}
	if len(groupBy.Items.List) != colNameNum {
		return fmt.Errorf("columns in group by should match columns in select")
	}

	for i, field := range fields {
		if field.WildCard != nil {
			err := fmt.Errorf("wildcard cannot be used in group by")
			return err
		}
		if expr, ok := field.Expr.(*ast.FormulaExpr); ok {
			qc.groupMap[expr.Text()] = i
			continue
		}
		if expr, ok := field.Expr.(ast.AggFuncNode); ok {
			qc.aggFuncList = append(qc.aggFuncList, expr)
			continue
		}
		col, ok := field.Expr.(*ast.ColumnNameExpr)
		if !ok {
			err := fmt.Errorf("%s is not a column and should not appear in group by", field.Expr.Text())
			return err
		}
		var key string
		if col.BaseID == "" {
			key = col.Key
		} else {
			key = MakeTableKey(col.BaseID, col.TableID, col.Key)
		}
		qc.groupMap[key] = i

	}
	for _, item := range groupBy.Items.List {
		_, _, err := item.Expr.Check(qc.tblRefs, qc.tblCols, qc.fieldAlias)
		if err != nil {
			return err
		}

		if expr, ok := item.Expr.(*ast.FormulaExpr); ok {
			if _, ok := qc.groupMap[expr.Text()]; !ok {
				err := fmt.Errorf("columns in group by should match columns in select")
				return err
			}
			continue
		}

		col, ok := item.Expr.(*ast.ColumnNameExpr)
		if !ok {
			err := fmt.Errorf("%s is not a column and should not appear in group by", item.Expr.Text())
			return err
		}

		var key string
		if col.BaseID == "" {
			key = col.Key
		} else {
			key = MakeTableKey(col.BaseID, col.TableID, col.Key)
		}
		if _, ok := qc.groupMap[key]; !ok {
			err := fmt.Errorf("columns in group by should match columns in select")
			return err
		}
	}
	return nil
}

func checkSQLHaving(qc *queryContext, having *ast.HavingClause) error {
	if having == nil {
		return nil
	}
	_, _, err := checkExpr(qc, having.Expr, qc.fieldAlias)
	if err != nil {
		return err
	}
	having.Expr.Walk(func(node formulaAST.Walkable) bool {
		// stop walking if error
		if err != nil {
			return false
		}
		// expressions in having clauses can only refer to columns in grouping
		// list or aggregated functions.
		switch x := node.(type) {
		case *ast.ColumnNameExpr:
			var key string
			if x.BaseID == "" {
				key = x.Key
			} else {
				key = MakeTableKey(x.BaseID, x.TableID, x.Key)
			}
			if _, ok := qc.groupMap[key]; !ok {
				outputKey := x.Key
				if x.BaseID != "" {
					outputKey = MakeTableKey(x.BaseID, x.Table, x.Name)
				}
				err = fmt.Errorf("column \"%v\" must appear in the GROUP BY clause or be used in an aggregate function", outputKey)
				return false
			}
		case *ast.FormulaExpr:
			if _, ok := qc.groupMap[x.Text()]; !ok {
				err = fmt.Errorf("expression \"%v\" must appear in the GROUP BY clause or be used in an aggregate function", x.Text())
			}
			return false
		case ast.AggFuncNode:
			qc.aggFuncList = append(qc.aggFuncList, x)
			return false
		}
		return true
	})
	return err
}

func checkSQLOrder(qc *queryContext, orderBy *ast.OrderByClause) error {
	if orderBy == nil {
		return nil
	}
	for _, item := range orderBy.Items.List {
		_, _, err := item.Expr.Check(qc.tblRefs, qc.tblCols, qc.fieldAlias)
		if err != nil {
			return err
		}

		if _, ok := item.Expr.(*ast.FormulaExpr); ok {
			continue
		}

		_, ok := item.Expr.(*ast.ColumnNameExpr)
		if !ok {
			_, ok := item.Expr.(ast.AggFuncNode)
			if !ok {
				return fmt.Errorf("%s is not a column or aggregate function,it should not appear in order by", item.Expr.Text())
			}
		}
	}
	return nil
}

func checkSQLLimit(limit *ast.Limit) error {
	if limit.Count < 0 {
		return fmt.Errorf("LIMIT must not be negative")
	}
	if limit.Offset < 0 {
		return fmt.Errorf("OFFSET must not be negative")
	}
	if limit.Count > int64(SQLConfig.ResultRowsHardLimit) {
		limit.Count = int64(SQLConfig.ResultRowsHardLimit)
	}
	return nil
}

// TableColumn stores table name and column key retrieved by extractRefColumns()
type TableColumn struct {
	BaseID    string
	TableName string
	ColumnKey string
}

func extractRefColumns(qc *queryContext, stmt *ast.SelectStmt) error {
	refColumns := make(map[TableColumn]int)
	filterColumns := make(map[TableColumn]int)

	for _, field := range qc.selectList {
		extractRefColumnsFromExpr(qc, refColumns, field.Expr)
	}

	if stmt.From != nil {
		for _, ref := range stmt.From.Refs.List {
			walkJoinTables(ref, func(node *ast.JoinTable) error {
				extractRefColumnsFromExpr(qc, refColumns, node.On)
				return nil
			})
		}
	}

	extractRefColumnsFromExpr(qc, refColumns, stmt.Where)
	extractRefColumnsFromExpr(qc, filterColumns, stmt.Where)
	if stmt.GroupBy != nil {
		for _, item := range stmt.GroupBy.Items.List {
			extractRefColumnsFromExpr(qc, refColumns, item.Expr)
		}
	}
	if stmt.Having != nil {
		extractRefColumnsFromExpr(qc, refColumns, stmt.Having.Expr)
	}
	if stmt.OrderBy != nil {
		for _, item := range stmt.OrderBy.Items.List {
			extractRefColumnsFromExpr(qc, refColumns, item.Expr)
		}
	}

	for tc := range refColumns {
		key := MakeTableKey(tc.BaseID, tc.TableName)
		qc.RefColumns[key] = append(qc.RefColumns[key], tc.ColumnKey)
	}

	for tc, count := range refColumns {
		if count <= 1 {
			continue
		}
		key := MakeTableKey(tc.BaseID, tc.TableName)
		reusedColumnIndex, ok := qc.ReusedColumns[key]
		if !ok {
			reusedColumnIndex = make(map[string]int)
			qc.ReusedColumns[key] = reusedColumnIndex
		}

		if _, ok := reusedColumnIndex[tc.ColumnKey]; !ok {
			reusedColumnIndex[tc.ColumnKey] = len(reusedColumnIndex)
		}
	}

	for tc := range filterColumns {
		key := MakeTableKey(tc.BaseID, tc.TableName)
		qc.FilterColumns[key] = append(qc.FilterColumns[key], tc.ColumnKey)
	}

	return nil
}

func extractRefColumnsFromExpr(qc *queryContext, tcs map[TableColumn]int, node ast.ExprNode) {
	if node == nil {
		return
	}
	node.Walk(func(walkable formulaAST.Walkable) bool {
		switch expr := walkable.(type) {
		case *ast.ColumnNameExpr:
			if expr.Table != "" {
				tc := TableColumn{
					BaseID:    expr.BaseID,
					TableName: expr.Table,
					ColumnKey: expr.Key,
				}
				if index, ok := tcs[tc]; ok {
					tcs[tc] = index + 1
				} else {
					tcs[tc] = 1
				}
				expr.JoinIndex = qc.tableJoinIndex[MakeTableKey(expr.BaseID, expr.TableID)]
			}
		case *formulaAST.SQLColumnExpr:
			tc := TableColumn{
				BaseID:    expr.BaseID,
				TableName: expr.TableName,
				ColumnKey: expr.Key,
			}
			if index, ok := tcs[tc]; ok {
				tcs[tc] = index + 1
			} else {
				tcs[tc] = 1
			}
			expr.JoinIndex = qc.tableJoinIndex[MakeTableKey(expr.BaseID, expr.TableID)]
		case *ast.IsNullExpr:
			// RefColumns is only used to determine which columns need to be cached and which chunks need to be loaded.
			// Columns that are referenced solely by ast.IsNullExpr do not need to have their values fetched or stored, and therefore do not need to be added to RefColumns.
			if column, ok := expr.Expr.(*ast.ColumnNameExpr); ok && !sqltypes.IsVirtual(column.Type) {
				return false
			}
		}
		return true
	})
}

func extractAndCheckJoinConditions(qc *queryContext, stmt *ast.SelectStmt) error {
	if stmt.From == nil || len(stmt.From.Refs.List) <= 1 {
		return nil
	}

	qc.joinConditions = extractJoinConditions(qc, stmt.Where)
	err := checkJoinConditions(qc, stmt.From.Refs.List)
	if err != nil {
		return err
	}

	return nil
}

func extractInnerJoinConditions(qc *queryContext, stmt *ast.SelectStmt) error {
	if stmt.From == nil {
		return nil
	}

	for _, ref := range stmt.From.Refs.List {
		walkInnerJoinTables(ref, func(node *ast.JoinTable) error {
			conds := extractJoinConditions(qc, node.On)
			if len(conds) > 0 {
				qc.joinConditions = append(qc.joinConditions, conds...)
			}
			return nil
		})
	}
	return nil
}

// walkInnerJoinTables traverses an INNER JOIN subtree and invokes the callback
// for each INNER JOIN node.
func walkInnerJoinTables(rs ast.ResultSet, cb func(*ast.JoinTable) error) {
	if rs == nil {
		return
	}
	switch x := rs.(type) {
	case *ast.JoinTable:
		if x.Type != ast.InnerJoin {
			return
		}
		walkInnerJoinTables(x.Left, cb)
		walkInnerJoinTables(x.Right, cb)
		cb(x)
	}
}

func extractJoinConditions(qc *queryContext, node ast.ExprNode) []JoinCondition {
	var conds []JoinCondition
	switch x := node.(type) {
	case *ast.ParenthesesExpr:
		extractJoinConditions(qc, x.Expr)
	case *ast.BoolExpr:
		if x.BoolOp != ast.AndExprType {
			break
		}
		for _, arg := range x.Args {
			andConds := extractJoinConditions(qc, arg)
			if len(andConds) > 0 {
				conds = append(conds, andConds...)
			}
		}
	case *ast.BinaryOpExpr:
		if x.Op != ast.EQ {
			break
		}
		exprL, ok := x.L.(*ast.ColumnNameExpr)
		if !ok {
			break
		}
		exprR, ok := x.R.(*ast.ColumnNameExpr)
		if !ok {
			break
		}
		if exprL.BaseID == exprR.BaseID && exprL.Table == exprR.Table {
			break
		}
		condition := JoinCondition{
			Base1ID:     exprL.BaseID,
			Table1ID:    exprL.TableID,
			Table1Name:  exprL.Table,
			Column1Key:  exprL.Key,
			Column1Name: exprL.Name,
			Base2ID:     exprR.BaseID,
			Table2ID:    exprR.TableID,
			Table2Name:  exprR.Table,
			Column2Key:  exprR.Key,
			Column2Name: exprR.Name,
			Expr:        x,
			OpType:      plan.JoinOpEqual,
		}

		conds = append(conds, condition)
	case *ast.PatternInExpr:
		if x.Not || x.List != nil {
			break
		}
		exprL, ok := x.Expr.(*ast.ColumnNameExpr)
		if !ok {
			break
		}
		exprR, ok := x.ListColumn.(*ast.ColumnNameExpr)
		if !ok {
			break
		}
		if exprL.BaseID == exprR.BaseID && exprL.Table == exprR.Table {
			break
		}
		condition := JoinCondition{
			Base1ID:       exprL.BaseID,
			Table1ID:      exprL.TableID,
			Table1Name:    exprL.Table,
			Column1Key:    exprL.Key,
			Column1Name:   exprL.Name,
			Base2ID:       exprR.BaseID,
			Table2ID:      exprR.TableID,
			Table2Name:    exprR.Table,
			Column2Key:    exprR.Key,
			Column2Name:   exprR.Name,
			ListColumnKey: exprR.Key,
			Expr:          x,
			OpType:        plan.JoinOpIn,
		}

		conds = append(conds, condition)
	}

	return conds
}

func checkJoinColumn(qc *queryContext, baseID, tableID, columnKey string) (string, bool) {
	kvBase := qc.bases.KV[baseID]
	if kvBase == nil {
		return "", false
	}

	table, err := kvBase.GetTableByID(tableID, false, nil)
	if err != nil {
		return "", false
	}

	indexes := table.GetIndexes(bm.IndexMatchExact, columnKey)
	if len(indexes) == 0 {
		return "", false
	}

	return indexes[0].Id, indexes[0].IsPrimaryKey()
}

// checkJoinConditions checks if all tables in the query are connected together
// by at least one join condition.
func checkJoinConditions(qc *queryContext, refs []ast.ResultSet) error {
	tblRefs := []*ast.TableRef{}
	walkTableRefs(refs[0], func(x *ast.TableRef) error {
		tblRefs = append(tblRefs, x)
		return nil
	})

	for _, ref := range tblRefs {
		exploredTables := make(map[string]struct{})
		baseID := ref.Name.Schema
		traverseJoinTables(qc, baseID, ref.Name.Name, exploredTables)

		if len(exploredTables) >= len(refs) {
			return nil
		}
	}
	return fmt.Errorf("requires join condition on all referenced tables")
}

func traverseJoinTables(qc *queryContext, baseID, tableName string, exploredTables map[string]struct{}) {
	key := MakeTableKey(baseID, tableName)
	if _, ok := exploredTables[key]; !ok {
		exploredTables[key] = struct{}{}
	} else {
		return
	}

	for _, condition := range qc.joinConditions {
		switch tableName {
		case condition.Table1Name:
			traverseJoinTables(qc, condition.Base2ID, condition.Table2Name, exploredTables)
		case condition.Table2Name:
			traverseJoinTables(qc, condition.Base1ID, condition.Table1Name, exploredTables)
		}
	}
}

func prepareAutoLinks(qc *queryContext, user *utils.UserInfo) error {
	if err := extractRefColumnsFromFormulas(qc); err != nil {
		return err
	}
	qc.autoLinks = make(map[string][]*plan.PreparedAutoLink)

	for _, ref := range qc.tblRefs {
		key := MakeTableKey(ref.BaseID, ref.Name)
		if _, prepared := qc.autoLinks[key]; prepared {
			continue
		}

		qc.autoLinks[key] = nil

		preparedLinks := make(map[string]*plan.PreparedAutoLink)
		preparedFormulas := make(map[string]bool)
		table, err := qc.bases.KV[ref.BaseID].GetTableByID(ref.ID, false, qc.tx)
		if err != nil {
			return err
		}

		for _, columnKey := range qc.RefColumns[key] {
			column := table.ColumnsByKey[columnKey]
			if column == nil || (column.Type != "auto-link" && column.Type != "link-formula") {
				continue
			}
			if column.LinkResolveError != nil {
				return column.LinkResolveError
			}

			var autoLinkInfo *sqltypes.AutoLinkInfo
			var formulaInfo sqltypes.LinkFormulaInfo

			if column.Type == "auto-link" {
				autoLinkInfo = column.AutoLinkInfo
			} else if column.Type == "link-formula" {
				formulaInfo = *column.LinkFormulaInfo
				autoLinkInfo = column.AutoLinkInfo
			}

			if user != nil && !user.CanReadTableData(autoLinkInfo.OtherTableName) {
				return ErrTablePermissionDenied
			}

			prepared := preparedLinks[autoLinkInfo.ColumnKey]
			if prepared == nil {
				prepared = &plan.PreparedAutoLink{AutoLinkInfo: autoLinkInfo}
				preparedLinks[autoLinkInfo.ColumnKey] = prepared
				qc.autoLinks[key] = append(qc.autoLinks[key], prepared)
			}

			if column.Type == "auto-link" {
				prepared.ComputeAutoLink = true
			} else if column.Type == "link-formula" {
				if !preparedFormulas[columnKey] {
					linkedTable, err := table.Base.GetTableByID(autoLinkInfo.OtherTableID, false, qc.tx)
					if err != nil {
						return err
					}
					filter, keys, err := prepareLinkFormulaFilter(linkedTable, column)
					if err != nil {
						return fmt.Errorf("link-formula %s: %w", column.Name, err)
					}
					preparedFormulas[columnKey] = true
					prepared.LinkFormulas = append(prepared.LinkFormulas, plan.LinkFormula{
						LinkFormulaInfo: formulaInfo, Filter: filter, FilterColumns: keys,
					})
				}
			}

			// Matching keys are read by independent auto-link tasks, potentially
			// more than once even when they occur only once in the outer SQL.
			if qc.ReusedColumns[key] == nil {
				qc.ReusedColumns[key] = make(map[string]int)
			}
			matchColumnKey := autoLinkInfo.SrcMatchColumn.Key
			if _, exists := qc.ReusedColumns[key][matchColumnKey]; !exists {
				qc.ReusedColumns[key][matchColumnKey] = len(qc.ReusedColumns[key])
			}

			refColumns := qc.RefColumns[key]
			found := false
			for _, key := range refColumns {
				if key == autoLinkInfo.SrcMatchColumn.Key {
					found = true
					break
				}
			}
			if !found {
				qc.RefColumns[key] = append(qc.RefColumns[key], autoLinkInfo.SrcMatchColumn.Key)
			}
		}

		for _, prepared := range qc.autoLinks[key] {
			otherTable, err := table.Base.GetTableByID(prepared.OtherTableID, false, qc.tx)
			if err != nil {
				return err
			}
			keys := []string{"_pk", prepared.DstMatchColumn.Key}
			if prepared.ComputeAutoLink {
				keys = append(keys, prepared.DisplayColumn.Key)
			}
			for _, f := range prepared.LinkFormulas {
				keys = append(keys, f.TargetColumnKey)
			}
			prepared.TargetRefColumns, err = extractFormulas(otherTable, keys)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// prepareLinkFormulaFilter compiles a predicate on the target rows of an auto-link JOIN.
func prepareLinkFormulaFilter(table *bm.Table, column *sqltypes.Column) (ast.ExprNode, []string, error) {
	data, _ := column.Data.(map[string]any)
	if !column.DataBool("include_condition") {
		return nil, nil, nil
	}
	var conditions []any
	if value := data["conditions"]; value != nil {
		var ok bool
		conditions, ok = value.([]any)
		if !ok {
			return nil, nil, fmt.Errorf("conditions must be an array")
		}
	}
	if len(conditions) == 0 {
		return nil, nil, nil
	}

	const name = "linked"
	byKey := make(sqltypes.Columns, len(table.ColumnsByKey))
	byName := make(sqltypes.Columns, len(table.ColumnsByKey))
	for key, target := range table.ColumnsByKey {
		// Conditions store option IDs, but the SELECT check resolves strings by option names, which can repeat.
		if target.Type == formula.COLUMN_SINGLE_SELECT || target.Type == formula.COLUMN_MULTIPLE_SELECT {
			target = optionIDColumn(target)
		}
		byKey[key], byName[target.Name] = target, target
	}
	conditionTable := &bm.Table{Id: table.Id, Name: name, ColumnsByKey: byKey}
	condition, params, err := formula.FilterToTableCondition(conditionTable, column.DataString("condition_conjunction"), conditions)
	if err != nil || condition == "" {
		return nil, nil, err
	}

	node, err := parser.Parse("SELECT 1 FROM linked WHERE " + condition)
	if err != nil {
		return nil, nil, err
	}
	stmt := node.(*ast.SelectStmt)
	if err := bindSelectParams(stmt, params); err != nil {
		return nil, nil, err
	}
	key := MakeTableKey(table.Base.ID, name)
	refs := map[string]*ast.TableNameRef{key: {BaseID: table.Base.ID, ID: table.Id, Name: name}}
	if _, _, err := stmt.Where.Check(refs, map[string]sqltypes.Columns{key: byName}, nil); err != nil {
		return nil, nil, err
	}
	var keys []string
	stmt.Where.Walk(func(node formulaAST.Walkable) bool {
		if expr, ok := node.(*ast.ColumnNameExpr); ok {
			// Unlike an outer SQL scan, this JOIN needs values even for IS NULL.
			expr.JoinIndex = 1
			keys = append(keys, expr.Key)
		}
		return true
	})
	return stmt.Where, keys, nil
}

// optionIDColumn returns a query-local copy of a select column whose options are named by ID.
func optionIDColumn(target *sqltypes.Column) *sqltypes.Column {
	data, _ := target.Data.(map[string]any)
	options, _ := data["options"].([]any)
	idOptions := make([]any, 0, len(options))
	for _, option := range options {
		optionData, _ := option.(map[string]any)
		id, _ := optionData["id"].(string)
		if id != "" {
			idOptions = append(idOptions, map[string]any{"id": id, "name": id})
		}
	}
	column := &sqltypes.Column{Key: target.Key, Name: target.Name, Type: target.Type, Data: map[string]any{"options": idOptions}}
	column.FillColumnKind(nil)
	return column
}

func extractRefColumnsFromFormulas(qc *queryContext) error {
	for _, ref := range qc.tblRefs {
		key := MakeTableKey(ref.BaseID, ref.Name)
		table, err := qc.bases.KV[ref.BaseID].GetTableByID(ref.ID, false, qc.tx)
		if err != nil {
			return err
		}

		qc.RefColumns[key], err = extractFormulas(table, qc.RefColumns[key])
		if err != nil {
			return err
		}
	}
	return nil
}

// extractFormulas expands the requested column keys with all transitive formula
// dependencies recorded in cached operated_columns. The deduplicated result lets
// scans load indirectly referenced chunked values as well as explicit columns.
// Missing columns and cached dependency errors are returned to query checking.
func extractFormulas(table *bm.Table, keys []string) ([]string, error) {
	visited := make(map[string]bool)
	var result []string
	var visit func(string) error

	visit = func(key string) error {
		if visited[key] {
			return nil
		}

		visited[key] = true
		column := table.ColumnsByKey[key]
		if column == nil {
			return fmt.Errorf("no such column %s", key)
		}
		if column.LinkResolveError != nil {
			return column.LinkResolveError
		}

		result = append(result, key)
		if column.Type == "formula" {
			data, _ := column.Data.(map[string]any)
			dependencies, _ := data["operated_columns"].([]string)
			for _, dep := range dependencies {
				if err := visit(dep); err != nil {
					return err
				}
			}
		}
		return nil
	}

	for _, key := range keys {
		if err := visit(key); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func checkInsertStmt(qc *queryContext, stmt *ast.InsertStmt, params []interface{}, kv bool) error {
	err := fillParamsInInsertStmt(stmt, params)
	if err != nil {
		return err
	}

	name := stmt.Table.Name.Name

	user, _ := qc.ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if user != nil && !user.CanWriteTableData(name) {
		return ErrTablePermissionDenied
	}

	table, err := qc.kvBase.GetTableByName(name, false, qc.tx)
	if err != nil {
		return fmt.Errorf("table %s doesn't exist: %w", name, err)
	}
	qc.kvTable = table
	qc.TableName = name

	err = stmt.Insert.Check(table.ColumnsByName, table.Columns, kv)
	if err != nil {
		return err
	}

	return nil
}

func fillParamsInInsertStmt(stmt *ast.InsertStmt, params []interface{}) error {
	var err error
	for _, values := range stmt.Insert.Values {
		for _, expr := range values.Values {
			if params, err = fillParams(expr, params); err != nil {
				return err
			}
		}
	}
	if len(params) > 0 {
		return fmt.Errorf("too many parameters")
	}
	return nil
}

func checkUpdateStmt(qc *queryContext, stmt *ast.UpdateStmt, params []interface{}) error {
	err := parseFormulas(stmt.Where)
	if err != nil {
		return err
	}
	err = fillParamsInUpdateStmt(stmt, params)
	if err != nil {
		return err
	}

	name := stmt.Table.Name.Name

	user, _ := qc.ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if user != nil && !user.CanWriteTableData(name) {
		return ErrTablePermissionDenied
	}

	table, err := qc.kvBase.GetTableByName(name, false, qc.tx)
	if err != nil {
		return fmt.Errorf("table %s doesn't exist: %w", name, err)
	}
	qc.kvTable = table
	qc.TableName = name
	qc.tblRefs[MakeTableKey(qc.kvBase.ID, name)] = &ast.TableNameRef{BaseID: qc.kvBase.ID, ID: table.Id, Name: name}

	err = stmt.Set.Check(table.ColumnsByName)
	if err != nil {
		return err
	}

	if stmt.Where != nil {
		refs := make(map[string]*ast.TableNameRef)
		refs[MakeTableKey(qc.kvBase.ID, name)] = &ast.TableNameRef{BaseID: qc.kvBase.ID, Name: name}
		tblCols := make(map[string]sqltypes.Columns)
		columns, err := resolveAutoLinkColumnKinds(table)
		if err != nil {
			return err
		}
		tblCols[MakeTableKey(qc.kvBase.ID, name)] = columns
		qc.tblCols[MakeTableKey(qc.kvBase.ID, name)] = columns
		_, _, err = stmt.Where.Check(refs, tblCols, nil)
		if err != nil {
			return err
		}
	}

	refColumns := make(map[TableColumn]int)
	extractRefColumnsFromExpr(qc, refColumns, stmt.Where)
	for tc := range refColumns {
		key := MakeTableKey(qc.kvBase.ID, tc.TableName)
		qc.RefColumns[key] = append(qc.RefColumns[key], tc.ColumnKey)
		qc.FilterColumns[key] = append(qc.FilterColumns[key], tc.ColumnKey)
	}

	return prepareAutoLinks(qc, user)
}

func fillParamsInUpdateStmt(stmt *ast.UpdateStmt, params []interface{}) error {
	var err error
	for _, expr := range stmt.Set.Values {
		if params, err = fillParams(expr, params); err != nil {
			return err
		}
	}
	if params, err = fillParams(stmt.Where, params); err != nil {
		return err
	}
	if len(params) > 0 {
		return fmt.Errorf("too many parameters")
	}
	return nil
}

func checkDeleteStmt(qc *queryContext, stmt *ast.DeleteStmt, params []interface{}) error {
	err := parseFormulas(stmt.Where)
	if err != nil {
		return err
	}
	err = fillParamsInDeleteStmt(stmt, params)
	if err != nil {
		return err
	}

	name := stmt.Table.Name.Name

	user, _ := qc.ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if user != nil && !user.CanWriteTableData(name) {
		return ErrTablePermissionDenied
	}

	table, err := qc.kvBase.GetTableByName(name, false, qc.tx)
	if err != nil {
		return fmt.Errorf("table %s doesn't exist: %w", name, err)
	}
	qc.kvTable = table
	qc.TableName = name
	qc.tblRefs[MakeTableKey(qc.kvBase.ID, name)] = &ast.TableNameRef{BaseID: qc.kvBase.ID, ID: table.Id, Name: name}

	if stmt.Where != nil {
		refs := make(map[string]*ast.TableNameRef)
		refs[MakeTableKey(qc.kvBase.ID, name)] = &ast.TableNameRef{BaseID: qc.kvBase.ID, Name: name}
		tblCols := make(map[string]sqltypes.Columns)
		columns, err := resolveAutoLinkColumnKinds(table)
		if err != nil {
			return err
		}
		tblCols[MakeTableKey(qc.kvBase.ID, name)] = columns
		qc.tblCols[MakeTableKey(qc.kvBase.ID, name)] = columns
		_, _, err = stmt.Where.Check(refs, tblCols, nil)
		if err != nil {
			return err
		}
	}

	refColumns := make(map[TableColumn]int)
	extractRefColumnsFromExpr(qc, refColumns, stmt.Where)
	for tc := range refColumns {
		key := MakeTableKey(qc.kvBase.ID, tc.TableName)
		qc.RefColumns[key] = append(qc.RefColumns[key], tc.ColumnKey)
		qc.FilterColumns[key] = append(qc.FilterColumns[key], tc.ColumnKey)
	}

	return prepareAutoLinks(qc, user)
}

func fillParamsInDeleteStmt(stmt *ast.DeleteStmt, params []interface{}) error {
	var err error
	if params, err = fillParams(stmt.Where, params); err != nil {
		return err
	}
	if len(params) > 0 {
		return fmt.Errorf("too many parameters")
	}
	return nil
}

func checkCachedPlan(qc *queryContext, stmt *ast.SelectStmt, params []any, flags Flags) error {
	// Multi-statement queries are not cached.
	if stmt.Hash == "" {
		return nil
	}

	// Linked predicates can depend on values outside the outer query's cache key.
	for _, links := range qc.autoLinks {
		for _, link := range links {
			for _, formula := range link.LinkFormulas {
				if formula.Filter != nil {
					return nil
				}
			}
		}
	}

	qc.planCacheItem.Key = stmt.Hash
	qc.planCacheItem.Flags = flags
	qc.planCacheItem.Params = params
	qc.planCacheItem.Tables = make(map[string]string)
	qc.planCacheItem.TableSizes = make(map[string]int64)
	qc.planCacheItem.StatsMTimes = make(map[string]int64)

	for _, ref := range qc.tblRefs {
		base, ok := qc.bases.KV[ref.BaseID]
		if !ok {
			return fmt.Errorf("no such base: %v", ref.BaseID)
		}
		table, err := base.GetTableByID(ref.ID, false, qc.tx)
		if err != nil {
			return err
		}
		key := base.ID + ":" + table.Id
		qc.planCacheItem.Tables[key] = table.Hash

		stats, err := table.GetTableStats()
		if err != nil {
			continue
		}
		qc.planCacheItem.TableSizes[key] = stats.TableSize
		qc.planCacheItem.StatsMTimes[key] = stats.CreatedAt
	}

	// Auto-link plans also depend on target indexes and statistics, although
	// those tables are not explicitly present in the outer SQL statement.
	for _, links := range qc.autoLinks {
		for _, linkInfo := range links {
			base := qc.bases.KV[linkInfo.BaseID]
			otherTable, err := base.GetTableByID(linkInfo.OtherTableID, false, qc.tx)
			if err != nil {
				return err
			}
			key := otherTable.Base.ID + ":" + otherTable.Id
			if _, ok := qc.planCacheItem.Tables[key]; ok {
				continue
			}
			qc.planCacheItem.Tables[key] = otherTable.Hash
			if stats, err := otherTable.GetTableStats(); err == nil {
				qc.planCacheItem.TableSizes[key] = stats.TableSize
				qc.planCacheItem.StatsMTimes[key] = stats.CreatedAt
			}
		}
	}

	old, ok := planCache.Get(stmt.Hash)
	if !ok {
		return nil
	}
	// If the parameters, tables, table sizes, or table stats mtime have
	// changed significantly since the plan was cached, we consider the cached
	// plan to be stale and do not use it.
	if qc.planCacheItem.Flags != old.Flags {
		return nil
	}
	if !reflect.DeepEqual(qc.planCacheItem.Params, old.Params) {
		return nil
	}
	if !reflect.DeepEqual(qc.planCacheItem.Tables, old.Tables) {
		return nil
	}
	if !reflect.DeepEqual(qc.planCacheItem.TableSizes, old.TableSizes) {
		return nil
	}
	for k, v := range qc.planCacheItem.StatsMTimes {
		if v-old.StatsMTimes[k] > 3600 {
			return nil
		}
	}

	qc.planCacheItem.Plan = old.Plan
	return nil
}

func updateCachedPlan(item PlanCacheItem, plan *plan.PlanNode) {
	if item.Key == "" {
		return
	}

	item.Plan = plan
	planCache.Set(item)
}
