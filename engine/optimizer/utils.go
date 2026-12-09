package optimizer

import (
	"fmt"
	"strings"

	plans "github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

// eliminateParenthesesExpr removes ast.ParenthesesExpr recursively.
func eliminateParenthesesExpr(node ast.ExprNode) ast.ExprNode {
	switch x := node.(type) {
	case *ast.ParenthesesExpr:
		return eliminateParenthesesExpr(x.Expr)
	case *ast.BoolExpr:
		for i := range x.Args {
			x.Args[i] = eliminateParenthesesExpr(x.Args[i])
		}
		return x
	default:
		return node
	}
}

// distributeNotOp moves NOT expressions to the innermost level.
func distributeNotOp(node ast.ExprNode) ast.ExprNode {
	expr, ok := node.(*ast.BoolExpr)
	if !ok {
		return node
	}

	if expr.BoolOp == ast.NotExprType {
		subExp, ok := expr.Args[0].(*ast.BoolExpr)
		if !ok {
			return expr
		}

		// double negation elimination
		if subExp.BoolOp == ast.NotExprType {
			return distributeNotOp(subExp.Args[0])
		}

		// De Morgan's laws
		if subExp.BoolOp == ast.AndExprType {
			subExp.BoolOp = ast.OrExprType
		} else {
			subExp.BoolOp = ast.AndExprType
		}
		for i := range subExp.Args {
			subExp.Args[i] = &ast.BoolExpr{
				BoolOp: ast.NotExprType,
				Args:   []ast.ExprNode{subExp.Args[i]},
			}
		}
		expr = subExp
	}

	for i := range expr.Args {
		expr.Args[i] = distributeNotOp(expr.Args[i])
	}

	return expr
}

// columnCond represents conditions of a column.
// One minimum cost path will be generated from a columnCond.
// Values will be merged if possible.
type columnConds struct {
	// hasEqual indicates whether there is a BinaryExpr with simple equal
	// comparison, like a = 1. If the column referenced in the expression is
	// KindSlice, it will be resolved as HAS ALL OF expression.
	hasEqual bool
	eqKind   sqltypes.Kind
	eqValue  interface{}

	// hasLower indicates whether there is a comparison with >, >=, or BETWEEN,
	// like a > 1.
	hasLower bool
	loValue  interface{}
	lowerInc bool

	// hasUpper indicates whether there is a comparison with <, <=, or BETWEEN,
	// like a < 1.
	hasUpper bool
	upValue  interface{}
	upperInc bool

	// rangeKind is the kind of loValue or upValue (which should be same).
	rangeKind sqltypes.Kind

	// hasIn indicates whether there is a IN condition, like a IN (1, 2). If
	// the column referenced in the expression is KindSlice, it will be
	// resolved as HAS ANY OF expression.
	hasIN    bool
	inKind   sqltypes.Kind
	inValues []interface{}

	// hasLIKE indicates whether there is a LIKE condition that only matchs
	// prefix, like a LIKE 'abc%'.
	hasLIKE   bool
	likeValue string

	// hasALL indicates whether there is a HAS ALL OF condition, it only
	// applies to SliceKind columns.
	hasALL    bool
	allValues []string

	// hasAny indicates whether there is a HAS ANY OF condition, it only
	// applies to SliceKind columns.
	hasANY    bool
	anyValues []string

	// hasEXACTLY indicates whether there is a IS EXACTLY condition, it only
	// applies to SliceKind columns.
	hasEXACTLY    bool
	exactlyValues []string

	cname *ast.ColumnNameExpr
}

func resolveBinaryExpr(expr *ast.BinaryOpExpr, conds map[string]*columnConds) bool {
	op, cname, value, ok := normalizeBinaryExpr(expr)
	if !ok {
		return false
	}

	cond := conds[cname.Key]
	if cond == nil {
		cond = new(columnConds)
		cond.cname = cname
	}
	switch op {
	case ast.EQ:
		switch cname.Type {
		case "file", "image", "multiple-select", "collaborator", "list":
			return false
		default:
			cond.hasEqual = true
			cond.eqKind = value.K
			cond.eqValue = value.V
		}
	case ast.GE:
		c := sqltypes.Compare(value.V, cond.loValue)
		if !cond.hasLower || c > 0 {
			cond.hasLower = true
			cond.rangeKind = value.K
			cond.loValue = value.V
			cond.lowerInc = true
		}
	case ast.GT:
		c := sqltypes.Compare(value.V, cond.loValue)
		if !cond.hasLower || c > 0 {
			cond.hasLower = true
			cond.rangeKind = value.K
			cond.loValue = value.V
		}
	case ast.LE:
		c := sqltypes.Compare(value.V, cond.upValue)
		if !cond.hasUpper || c < 0 {
			cond.hasUpper = true
			cond.rangeKind = value.K
			cond.upValue = value.V
			cond.upperInc = true
		}
	case ast.LT:
		c := sqltypes.Compare(value.V, cond.upValue)
		if !cond.hasUpper || c < 0 {
			cond.hasUpper = true
			cond.rangeKind = value.K
			cond.upValue = value.V
		}
	default:
		return false
	}
	conds[cname.Key] = cond
	return true
}

func normalizeBinaryExpr(expr *ast.BinaryOpExpr) (op ast.OpCode, cname *ast.ColumnNameExpr, value *ast.ValueExpr, ok bool) {
	var reverse bool
	if e, ok := expr.L.(*ast.ColumnNameExpr); ok {
		cname = e
	}
	if e, ok := expr.R.(*ast.ValueExpr); ok {
		value = e
	}
	if e, ok := expr.R.(*ast.ColumnNameExpr); ok {
		cname = e
		reverse = true
	}
	if e, ok := expr.L.(*ast.ValueExpr); ok {
		value = e
		reverse = true
	}

	if cname == nil || value == nil {
		return
	}
	ok = true

	op = expr.Op
	if reverse {
		switch op {
		case ast.GE:
			op = ast.LE
		case ast.GT:
			op = ast.LT
		case ast.LE:
			op = ast.GE
		case ast.LT:
			op = ast.GT
		}
	}

	return
}

func resolveBetweenExpr(expr *ast.BetweenExpr, conds map[string]*columnConds) bool {
	if expr.Not {
		return false
	}

	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return false
	}
	valueL, ok := expr.L.(*ast.ValueExpr)
	if !ok {
		return false
	}
	valueR, ok := expr.R.(*ast.ValueExpr)
	if !ok {
		return false
	}

	cond := conds[cname.Key]
	if cond == nil {
		cond = new(columnConds)
		cond.cname = cname
	}
	c := sqltypes.Compare(valueL.V, cond.loValue)
	if !cond.hasLower || c > 0 {
		cond.hasLower = true
		cond.rangeKind = valueL.K
		cond.loValue = valueL.V
		cond.lowerInc = true
	}
	c = sqltypes.Compare(valueR.V, cond.upValue)
	if !cond.hasUpper || c < 0 {
		cond.hasUpper = true
		cond.rangeKind = valueR.K
		cond.upValue = valueR.V
		cond.upperInc = true
	}
	conds[cname.Key] = cond
	return true
}

func resolveInExpr(expr *ast.PatternInExpr, conds map[string]*columnConds) {
	if expr.Not || expr.List == nil {
		return
	}

	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return
	}
	var (
		kind   sqltypes.Kind
		values []interface{}
		// IN expr may contains duplicate values, we ignore it
		valMap = make(map[string]struct{})
	)
	for _, node := range expr.List.List {
		value, ok := node.(*ast.ValueExpr)
		if !ok {
			return
		}
		k := fmt.Sprint(value.V)
		if _, ok := valMap[k]; ok {
			continue
		}
		valMap[k] = struct{}{}
		kind = value.K
		values = append(values, value.V)
	}
	if len(values) == 0 {
		return
	}

	cond := conds[cname.Key]
	if cond == nil {
		cond = new(columnConds)
		cond.cname = cname
	}
	if cname.Kind == sqltypes.KindSlice {
		var strs []string
		for _, value := range values {
			str, ok := value.(string)
			if !ok {
				return
			}
			strs = append(strs, str)
		}
		cond.hasANY = true
		cond.anyValues = strs
	} else {
		cond.hasIN = true
		cond.inKind = kind
		cond.inValues = values
	}
	conds[cname.Key] = cond
}

func resolveLikeExpr(expr *ast.PatternLikeExpr, conds map[string]*columnConds) {
	if expr.Not || !expr.MatchCase {
		return
	}

	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return
	}
	value, ok := expr.Pattern.(*ast.ValueExpr)
	if !ok {
		return
	}
	str, ok := value.V.(string)
	if !ok || !strings.HasSuffix(str, "%") {
		return
	}
	str = strings.TrimSuffix(str, "%")
	if len(str) == 0 || strings.Count(str, "%") != 0 {
		return
	}

	cond := conds[cname.Key]
	if cond == nil {
		cond = new(columnConds)
		cond.cname = cname
	}
	cond.hasLIKE = true
	cond.likeValue = str
	conds[cname.Key] = cond
}

func resolveSliceExpr(expr *ast.ExtendedSliceExpr, conds map[string]*columnConds) {
	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return
	}
	var values []string
	for _, node := range expr.List.List {
		value, ok := node.(*ast.ValueExpr)
		if !ok {
			return
		}
		str, ok := value.V.(string)
		if !ok {
			return
		}
		values = append(values, str)
	}

	cond := conds[cname.Key]
	if cond == nil {
		cond = new(columnConds)
		cond.cname = cname
	}
	switch expr.Condition {
	case "hasAnyOf":
		cond.hasANY = true
		cond.anyValues = values
	case "hasAllOf":
		cond.hasALL = true
		cond.allValues = append(cond.allValues, values...)
	case "isExactly":
		cond.hasEXACTLY = true
		cond.exactlyValues = values
	default:
		return
	}
	conds[cname.Key] = cond
}

func getValueSelectivity(value interface{}, stats *sqltypes.ColumnStats) float64 {
	if value == nil {
		return stats.NullFreq
	}

	var (
		previousFreq float64
		selectivity  float64
	)
	for i, bucket := range stats.Buckets {
		if sqltypes.CompareAscNF(value, bucket.End) <= 0 || i == len(stats.Buckets)-1 {
			selectivity = (bucket.Freq - previousFreq) / float64(bucket.Dist)
			break
		}
		previousFreq = bucket.Freq
	}

	selectivity = selectivity * (1 - stats.NullFreq)
	return selectivity
}

func getPrefixSelectivity(prefix string, stats *sqltypes.ColumnStats) float64 {
	var (
		previousFreq float64
		selectivity  float64
	)
	for _, bucket := range stats.Buckets {
		begin, _ := bucket.Begin.(string)
		end, _ := bucket.End.(string)

		if len(begin) > len(prefix) {
			begin = begin[:len(prefix)]
		}
		if len(end) > len(prefix) {
			end = end[:len(prefix)]
		}
		cmpBegin := sqltypes.Compare(begin, prefix)
		cmpEnd := sqltypes.Compare(end, prefix)

		// The prefix string may has three relations to the bucket range.
		// 1. prefix string contains the bucket range
		// 2. prefix string overlaps the bucket range
		// 3. prefix string lays in the bucket range
		// When they partly overlaps (case 2 and 3), we assume that the prefix
		// string covers about 1/3 of bucket range.
		if cmpBegin == 0 && cmpEnd == 0 {
			selectivity += bucket.Freq - previousFreq
		} else if cmpBegin == 0 || cmpEnd == 0 {
			selectivity += (bucket.Freq - previousFreq) / 3
		} else if cmpBegin < 0 && cmpEnd > 0 {
			selectivity += (bucket.Freq - previousFreq) / 3
		}

		previousFreq = bucket.Freq
	}

	selectivity = selectivity * (1 - stats.NullFreq)
	return selectivity
}

func getRangeSelectivity(lo, up interface{}, stats *sqltypes.ColumnStats) float64 {
	var (
		i           int
		loFreq      float64
		upFreq      float64
		selectivity float64
	)
	if lo != nil {
		for ; i < len(stats.Buckets); i++ {
			if sqltypes.CompareAscNF(lo, stats.Buckets[i].End) < 0 {
				break
			}
			loFreq = stats.Buckets[i].Freq
		}
	} else {
		selectivity += stats.NullFreq
	}
	if up != nil {
		// Edge case: when the up value is below the minimum bucket, upFreq
		// should be zero.
		upFreq = 0
		for ; i < len(stats.Buckets); i++ {
			if sqltypes.CompareAscNF(up, stats.Buckets[i].Begin) < 0 {
				break
			}
			upFreq = stats.Buckets[i].Freq
		}
	} else {
		// When the upper bound is not specified, upFreq defaults to 1.
		upFreq = 1
	}
	selectivity += (upFreq - loFreq) * (1 - stats.NullFreq)

	return selectivity
}

func getCardinality(qc *queryContext, baseID, tableID, columnKey string) (float64, bool) {
	stats, ok := getColumnStats(qc, baseID, tableID, columnKey)
	if !ok {
		return 0, false
	}

	var cardinality int64
	for _, bucket := range stats.Buckets {
		cardinality += bucket.Dist
	}
	return float64(cardinality), true
}

func getElementsCount(qc *queryContext, baseID, tableID, columnKey string) float64 {
	stats, ok := getColumnStats(qc, baseID, tableID, columnKey)
	if !ok {
		return 1
	}

	if stats.ElementsCount > 0 {
		return stats.ElementsCount
	}

	return 1
}

func getCartesianProduct(qc *queryContext, keys []plans.SortKey) float64 {
	var result float64 = 1

	for _, key := range keys {
		cardinality, _ := getCardinality(qc, key.BaseID, key.TableID, key.ColumnKey)
		if cardinality == 0 {
			result *= 1 / DEFAULT_SEL
		} else {
			result *= cardinality
		}
	}

	return result
}

func getSortKey(qc *queryContext, baseID, tableID, columnKey string) plans.SortKey {
	var key plans.SortKey
	key.BaseID = baseID
	key.TableID = tableID
	key.ColumnKey = columnKey
	key.JoinIndex = qc.tableJoinIndex[MakeTableKey(baseID, tableID)]
	return key
}

func getSortKeysFromGroup(qc *queryContext, group *ast.GroupByClause) (keys []plans.SortKey, exprs []ast.ExprNode) {
	if group == nil {
		return
	}
	for _, item := range group.Items.List {
		switch expr := item.Expr.(type) {
		case *ast.ColumnNameExpr:
			var singleGroup bool
			kvBase := qc.kvBase
			if expr.BaseID != "" {
				kvBase = qc.bases.KV[expr.BaseID]
				if kvBase == nil {
					break
				}

			}
			if expr.Table != "" {
				tb, err := kvBase.GetTableByID(expr.TableID, false, qc.tx)
				if err != nil {
					break
				}
				col := tb.ColumnsByKey[expr.Key]
				if col != nil {
					realType, _ := col.RealColumnTypeAndData()
					singleGroup = realType == "multiple-select" || realType == "collaborator" || realType == "list"
				}
			}

			keys = append(keys, plans.SortKey{
				BaseID:          expr.BaseID,
				TableID:         expr.TableID,
				ColumnKey:       expr.Key,
				JoinIndex:       qc.tableJoinIndex[MakeTableKey(expr.BaseID, expr.TableID)],
				MultiValueGroup: singleGroup,
			})
		case *ast.FormulaExpr:
			keys = append(keys, plans.SortKey{
				ColumnKey: expr.Text(),
			})
		default:
			return
		}
		exprs = append(exprs, item.Expr)
	}
	return
}

func getSortKeysFromOrder(qc *queryContext, order *ast.OrderByClause) (keys []plans.SortKey, exprs []ast.ExprNode) {
	if order == nil {
		return
	}
	for _, item := range order.Items.List {
		switch expr := item.Expr.(type) {
		case *ast.ColumnNameExpr:
			sortMap := getSelectColSortMap(qc, expr.BaseID, expr.TableID, expr.Key)
			keys = append(keys, plans.SortKey{
				BaseID:    expr.BaseID,
				TableID:   expr.TableID,
				ColumnKey: expr.Key,
				JoinIndex: qc.tableJoinIndex[MakeTableKey(expr.BaseID, expr.TableID)],
				SortMap:   sortMap,
				Reverse:   item.Desc,
			})
		case ast.AggFuncNode:
			keys = append(keys, plans.SortKey{
				ColumnKey: expr.Text(),
				Reverse:   item.Desc,
			})
		case *ast.FormulaExpr:
			keys = append(keys, plans.SortKey{
				ColumnKey: expr.Text(),
				Reverse:   item.Desc,
			})
		default:
			return
		}
		exprs = append(exprs, item.Expr)
	}
	return
}

func getSelectColSortMap(qc *queryContext, baseID, tableID, columnKey string) map[string]int {
	kvBase := qc.bases.KV[baseID]
	if kvBase == nil {
		return nil
	}
	kvTable, err := kvBase.GetTableByID(tableID, false, qc.tx)
	if err != nil {
		return nil
	}
	column := kvTable.ColumnsByKey[columnKey]
	if column == nil {
		return nil
	}
	realType, data := column.RealColumnTypeAndData()

	if realType != "multiple-select" && realType != "single-select" {
		return nil
	}

	dataMap, ok := data.(map[string]interface{})
	if !ok {
		return nil
	}
	options, ok := dataMap["options"].([]interface{})
	if !ok {
		return nil
	}

	sortMap := make(map[string]int)
	for i, opt := range options {
		optMap := opt.(map[string]interface{})
		sortMap[optMap["id"].(string)] = i
	}
	return sortMap
}

func getSortKeysFromDistinct(qc *queryContext, fields []*ast.SelectField) (keys []plans.SortKey, exprs []ast.ExprNode) {
	for _, field := range fields {
		if expr, ok := field.Expr.(*ast.ColumnNameExpr); ok {
			keys = append(keys, plans.SortKey{
				BaseID:    expr.BaseID,
				TableID:   expr.TableID,
				ColumnKey: expr.Key,
				JoinIndex: qc.tableJoinIndex[MakeTableKey(expr.BaseID, expr.TableID)],
			})
			exprs = append(exprs, field.Expr)
		} else if field.Expr != nil {
			keys = append(keys, plans.SortKey{
				ColumnKey: field.Expr.Text(),
			})
			exprs = append(exprs, field.Expr)
		} else {
			break
		}
	}
	return
}

// commonSortPrefix returns the common prefix length of sort keys.
// nodes should contains origin expressions of the second sort key array. If a
// sort key does not match the other one, the implicit sort key (if exist in
// the node) will be checked.
func commonSortPrefix(a, b []plans.SortKey, nodes []ast.ExprNode) int {
	var i int

	for ; i < len(a) && i < len(b); i++ {
		if a[i].Reverse != b[i].Reverse {
			break
		}

		if a[i].ColumnKey == b[i].ColumnKey {
			continue
		}

		x, ok := nodes[i].(ast.ImplicitSortKey)
		if !ok {
			break
		}

		key, ok := x.ImplicitSortKey()
		if ok && a[i].ColumnKey == key {
			continue
		}

		break
	}

	return i
}

func checkExtendedFields(qc *queryContext, fields []*ast.SelectField) ([]plans.ExtendedField, map[string][]string) {
	extendedFieldKeys := make([]plans.ExtendedField, 0)
	exists := make(map[string]struct{})
	assistsAvgKeysMap := make(map[string][]string)

	for i, field := range fields {
		p := qc.projections[i]
		extendedFieldKeys = append(extendedFieldKeys, getExtendedField(p.ColumnKey, field.Expr))
		exists[field.Expr.Text()] = struct{}{}
		if avg, ok := field.Expr.(*ast.AggAvgFuncExpr); ok {
			sum := &ast.AggSumFuncExpr{
				Expr:     avg.Expr,
				Distinct: avg.Distinct,
			}
			count := &ast.AggCountFuncExpr{
				Expr:     avg.Expr,
				Distinct: avg.Distinct,
			}
			qc.aggFuncList = append(qc.aggFuncList, sum, count)
			if _, ok := exists[sum.Text()]; !ok {
				extendedFieldKeys = append(extendedFieldKeys, getExtendedField(sum.Text(), sum))
				exists[sum.Text()] = struct{}{}
			}
			if _, ok := exists[count.Text()]; !ok {
				extendedFieldKeys = append(extendedFieldKeys, getExtendedField(count.Text(), count))
				exists[count.Text()] = struct{}{}
			}
			assistsAvgKeysMap[avg.Text()] = []string{
				sum.Text(),
				count.Text(),
			}
		}
	}

	return extendedFieldKeys, assistsAvgKeysMap
}

func getExtendedField(key string, expr ast.ExprNode) plans.ExtendedField {
	switch expr.(type) {
	case *ast.AggAvgFuncExpr:
		return plans.ExtendedField{
			Key:  key,
			Type: "avg",
			Expr: expr,
		}
	case *ast.AggSumFuncExpr:
		return plans.ExtendedField{
			Key:  key,
			Type: "sum",
			Expr: expr,
		}
	case *ast.AggCountFuncExpr:
		return plans.ExtendedField{
			Key:  key,
			Type: "count",
			Expr: expr,
		}
	case *ast.AggMinFuncExpr:
		return plans.ExtendedField{
			Key:  key,
			Type: "min",
			Expr: expr,
		}
	case *ast.AggMaxFuncExpr:
		return plans.ExtendedField{
			Key:  key,
			Type: "max",
			Expr: expr,
		}
	default:
		return plans.ExtendedField{
			Key:  key,
			Type: "normal",
			Expr: expr,
		}
	}
}

func walkTableRefs(rs ast.ResultSet, cb func(*ast.TableRef) error) error {
	if rs == nil {
		return nil
	}
	switch x := rs.(type) {
	case *ast.TableRef:
		return cb(x)
	case *ast.JoinTable:
		if err := walkTableRefs(x.Left, cb); err != nil {
			return err
		}
		if err := walkTableRefs(x.Right, cb); err != nil {
			return err
		}
		return nil
	}
	return fmt.Errorf("invalid result set")
}

func walkJoinTables(rs ast.ResultSet, cb func(*ast.JoinTable) error) error {
	if rs == nil {
		return nil
	}
	switch x := rs.(type) {
	case *ast.JoinTable:
		if err := walkJoinTables(x.Left, cb); err != nil {
			return err
		}
		if err := cb(x); err != nil {
			return err
		}
		if err := walkJoinTables(x.Right, cb); err != nil {
			return err
		}
		return nil
	}
	return nil
}
