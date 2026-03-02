package optimizer

import (
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const (
	// DEFAULT_SEL is the default selectivity for unindexed columns, which
	// supposed to have higher uniqueness.
	DEFAULT_SEL       float64 = 0.005
	DEFAULT_MATCH_SEL float64 = 0.01
	DEFAULT_RANGE_SEL float64 = 0.3
	// In practice, we tries to avoid zero selectivity. Instead, a relative
	// small value is used.
	DEFAULT_ZERO_SEL float64 = 0.00001
)

func estimateSelectivity(qc *queryContext, node ast.ExprNode) float64 {
	var selectivity float64
	switch x := node.(type) {
	case *ast.BoolExpr:
		selectivity = selectByBoolExpr(qc, x)
	case *ast.IsTruthExpr:
		selectivity = selectByIsTruthExpr(qc, x)
	case *ast.ParenthesesExpr:
		selectivity = estimateSelectivity(qc, x.Expr)
	case *ast.BinaryOpExpr:
		selectivity = selectByBinaryOpExpr(qc, x)
	case *ast.IsNullExpr:
		selectivity = selectByIsNullExpr(qc, x)
	case *ast.ExtendedSliceExpr:
		selectivity = selectByExtendedSliceExpr(qc, x)
	case *ast.PatternLikeExpr:
		selectivity = selectByPatternLikeExpr(qc, x)
	case *ast.PatternInExpr:
		selectivity = selectByPatternInExpr(qc, x)
	case *ast.BetweenExpr:
		selectivity = selectByBetweenExpr(qc, x)
	case nil:
		selectivity = 1
	default:
		selectivity = DEFAULT_SEL
	}

	// For unusual selectivity, we use a threshold to avoid the selectivity
	// exceeds 1.
	if selectivity > 1 {
		selectivity = 1
	}

	// Zero selectivity is possible, but it makes cost calculation complex.
	if selectivity < DEFAULT_ZERO_SEL {
		selectivity = DEFAULT_ZERO_SEL
	}

	return selectivity
}

func selectByBoolExpr(qc *queryContext, expr *ast.BoolExpr) float64 {
	var selectivity float64
	if expr.BoolOp == ast.AndExprType {
		selectivity = selectByAndExpr(qc, expr)
	} else if expr.BoolOp == ast.OrExprType {
		var product float64 = 1
		for _, node := range expr.Args {
			value := estimateSelectivity(qc, node)
			selectivity += value
			product *= value
		}
		selectivity -= product
	} else if expr.BoolOp == ast.NotExprType {
		selectivity = 1 - estimateSelectivity(qc, expr.Args[0])
	}
	return selectivity
}

func selectByAndExpr(qc *queryContext, expr *ast.BoolExpr) float64 {
	var selectivity float64 = 1

	// Before estimating selectivity of each subexpression in AND, we try to
	// aggregate range condition for same columns. (e.g. foo > 3 AND foo < 7)
	conds := make(map[string]*columnConds)
	for _, node := range expr.Args {
		switch x := node.(type) {
		case *ast.BinaryOpExpr:
			// the equal operator is excluded
			if x.Op == ast.GE || x.Op == ast.GT ||
				x.Op == ast.LE || x.Op == ast.LT {
				ok := resolveBinaryExpr(x, conds)
				if ok {
					continue
				}
			}
		case *ast.BetweenExpr:
			ok := resolveBetweenExpr(x, conds)
			if ok {
				continue
			}
		}

		// default estimation for unresolvable subexpression
		selectivity *= estimateSelectivity(qc, node)
	}

	// Then, we update the selectivity through aggregated conditions.
	for _, cond := range conds {
		if cond.hasLower && cond.hasUpper {
			selectivity *= selectByRange(qc, cond.cname, cond.loValue, cond.upValue)
		} else if cond.hasLower {
			selectivity *= selectByRange(qc, cond.cname, cond.loValue, nil)
		} else if cond.hasUpper {
			selectivity *= selectByRange(qc, cond.cname, nil, cond.upValue)
		}
	}

	return selectivity
}

func selectByIsTruthExpr(qc *queryContext, expr *ast.IsTruthExpr) float64 {
	e := new(ast.BinaryOpExpr)
	e.L = expr.Expr
	if expr.Not {
		e.Op = ast.NE
	} else {
		e.Op = ast.EQ
	}
	if expr.True {
		e.R = &ast.ValueExpr{K: sqltypes.KindBool, V: true}
	} else {
		e.R = &ast.ValueExpr{K: sqltypes.KindBool, V: false}
	}
	return selectByBinaryOpExpr(qc, e)
}

func selectByBinaryOpExpr(qc *queryContext, expr *ast.BinaryOpExpr) float64 {
	op, cname, value, ok := normalizeBinaryExpr(expr)
	if !ok {
		switch expr.Op {
		case ast.LT, ast.LE, ast.GT, ast.GE:
			return DEFAULT_RANGE_SEL
		case ast.NE:
			return 1 - DEFAULT_SEL
		default:
			return DEFAULT_SEL
		}
	}
	switch op {
	case ast.EQ:
		return selectByEqual(qc, cname, value.V)
	case ast.NE:
		return 1 - selectByEqual(qc, cname, value.V)
	case ast.GE, ast.GT:
		return selectByRange(qc, cname, value.V, nil)
	case ast.LE, ast.LT:
		return selectByRange(qc, cname, nil, value.V)
	}
	return DEFAULT_SEL
}

func selectByIsNullExpr(qc *queryContext, expr *ast.IsNullExpr) float64 {
	var selectivity float64
	if cname, ok := expr.Expr.(*ast.ColumnNameExpr); ok {
		if stats, _ := getColumnStats(qc, cname.BaseID, cname.TableID, cname.Key); stats != nil {
			selectivity = stats.NullFreq
		} else {
			selectivity = DEFAULT_SEL
		}
	} else {
		selectivity = DEFAULT_SEL
	}
	if expr.Not {
		selectivity = 1 - selectivity
	}
	return selectivity
}

func selectByExtendedSliceExpr(qc *queryContext, expr *ast.ExtendedSliceExpr) float64 {
	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return DEFAULT_SEL
	}
	values := []string{}
	for _, item := range expr.List.List {
		value, ok := item.(*ast.ValueExpr)
		if !ok {
			return DEFAULT_SEL
		}
		str, ok := value.V.(string)
		if !ok {
			return DEFAULT_SEL
		}
		values = append(values, str)
	}
	var selectivity float64
	switch expr.Condition {
	case "isExactly", "hasAllOf":
		var minimum float64 = 1
		for _, value := range values {
			s := selectByEqual(qc, cname, value)
			if minimum > s {
				minimum = s
			}
		}
		selectivity = minimum
	case "hasAnyOf", "hasNoneOf":
		for _, value := range values {
			selectivity += selectByEqual(qc, cname, value)
		}
		if selectivity > 1 {
			selectivity = 1
		}
		if expr.Condition == "hasNoneOf" {
			selectivity = 1 - selectivity
		}
	}
	return selectivity
}

func selectByPatternLikeExpr(qc *queryContext, expr *ast.PatternLikeExpr) float64 {
	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return DEFAULT_MATCH_SEL
	}
	stats, ok := getColumnStats(qc, cname.BaseID, cname.TableID, cname.Key)
	if !ok {
		return DEFAULT_MATCH_SEL
	}
	value, ok := expr.Pattern.(*ast.ValueExpr)
	if !ok {
		return DEFAULT_MATCH_SEL
	}
	str, ok := value.V.(string)
	if !ok || !strings.HasSuffix(str, "%") {
		return DEFAULT_MATCH_SEL
	}
	str = strings.TrimSuffix(str, "%")
	if len(str) == 0 || strings.Count(str, "%") != 0 {
		return DEFAULT_MATCH_SEL
	}
	freq := getPrefixSelectivity(str, stats)
	if expr.Not {
		freq = 1 - freq
	}
	return freq
}

func selectByPatternInExpr(qc *queryContext, expr *ast.PatternInExpr) float64 {
	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return DEFAULT_SEL
	}
	var selectivity float64
	if expr.List != nil {
		for _, item := range expr.List.List {
			if value, ok := item.(*ast.ValueExpr); ok {
				selectivity += selectByEqual(qc, cname, value.V)
			} else {
				selectivity += DEFAULT_SEL
			}
		}
	} else {
		// When a regular column is used with a list column in an IN expression, expr.List is nil.
		selectivity = DEFAULT_SEL
	}
	if selectivity > 1 {
		selectivity = 1
	}
	if expr.Not {
		selectivity = 1 - selectivity
	}
	return selectivity
}

func selectByBetweenExpr(qc *queryContext, expr *ast.BetweenExpr) float64 {
	cname, ok := expr.Expr.(*ast.ColumnNameExpr)
	if !ok {
		return DEFAULT_RANGE_SEL
	}
	lvalue, ok := expr.L.(*ast.ValueExpr)
	if !ok {
		return DEFAULT_RANGE_SEL
	}
	rvalue, ok := expr.R.(*ast.ValueExpr)
	if !ok {
		return DEFAULT_RANGE_SEL
	}
	selectivity := selectByRange(qc, cname, lvalue.V, rvalue.V)
	if expr.Not {
		selectivity = 1 - selectivity
	}
	return selectivity
}

func selectByEqual(qc *queryContext, cname *ast.ColumnNameExpr, value interface{}) float64 {
	stats, ok := getColumnStats(qc, cname.BaseID, cname.TableID, cname.Key)
	if !ok {
		return DEFAULT_SEL
	}
	return getValueSelectivity(value, stats)
}

func selectByRange(qc *queryContext, cname *ast.ColumnNameExpr, lower, upper interface{}) float64 {
	stats, ok := getColumnStats(qc, cname.BaseID, cname.TableID, cname.Key)
	if !ok {
		return DEFAULT_RANGE_SEL
	}
	return getRangeSelectivity(lower, upper, stats)
}

func getColumnStats(qc *queryContext, baseID, tableID, columnKey string) (*sqltypes.ColumnStats, bool) {
	kvBase := qc.bases.KV[baseID]
	if kvBase == nil {
		return nil, false
	}
	kvTable, _ := kvBase.GetTableByID(tableID, false, qc.tx)
	if kvTable == nil {
		return nil, false
	}
	ht, _ := kvTable.GetColumnStats(columnKey)
	if ht == nil || len(ht.Buckets) == 0 {
		return ht, false
	}
	return ht, true
}

// estimateRowSizeByColumns is used to estimate row size based on columns of table.
func estimateRowSizeByColumns(columns []*sqltypes.Column) float64 {
	rowSize := 0
	for _, column := range columns {
		switch column.Kind {
		case sqltypes.KindBool:
			rowSize += sqltypes.SizeOf(true)
		case sqltypes.KindFloat64:
			rowSize += sqltypes.SizeOf(float64(0))
		case sqltypes.KindFloat32:
			rowSize += sqltypes.SizeOf(float32(0))
		case sqltypes.KindInt:
			rowSize += sqltypes.SizeOf(int64(0))
		case sqltypes.KindString:
			rowSize += sqltypes.SizeOf("")
		case sqltypes.KindTime:
			rowSize += sqltypes.SizeOf(time.Time{})
		case sqltypes.KindSlice:
			rowSize += sqltypes.SizeOf(sqltypes.NewSQLSlice(column.ElmtKind))
		}
	}

	return float64(rowSize)
}
