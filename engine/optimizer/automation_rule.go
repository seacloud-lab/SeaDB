package optimizer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seafileltd/sea-db/engine/formula"
	formulaAST "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

// CompileAutomationRuleFilter returns the predicate and the distinct column
// keys needed to evaluate it against a single row. Only [] has no predicate.
func CompileAutomationRuleFilter(table *bm.Table, rule bm.AutomationRule) (ast.ExprNode, []string, error) {
	if rule.Filters == nil {
		return nil, nil, fmt.Errorf("filters must be an array")
	}
	if rule.FilterConjunction != "and" && rule.FilterConjunction != "or" {
		return nil, nil, fmt.Errorf(`filter_conjunction must be "and" or "or"`)
	}
	if len(rule.Filters) == 0 {
		return nil, nil, nil
	}

	const name = "automation_rule"
	columnRef := func(column *sqltypes.Column) ast.ColumnNameExpr {
		return ast.ColumnNameExpr{
			Name: column.Name, Key: column.Key, Table: name, TableID: table.Id, BaseID: table.Base.ID,
			Type: column.Type, Kind: column.Kind,
		}
	}
	byKey := make(sqltypes.Columns, len(rule.Filters))
	byName := make(sqltypes.Columns, len(rule.Filters))
	conditions := make([]any, 0, len(rule.Filters))
	for i, filter := range rule.Filters {
		column := byKey[filter.ColumnKey]
		if column == nil {
			column = table.ColumnsByKey[filter.ColumnKey]
			if column == nil || filter.ColumnKey == "_pk" {
				return nil, nil, fmt.Errorf("filter %d: invalid column_key %q", i+1, filter.ColumnKey)
			}
			if column.Type == formula.COLUMN_SINGLE_SELECT {
				column = optionIDColumn(column)
			}
			byKey[filter.ColumnKey], byName[column.Name] = column, column
		}
		term, err := automationFilterTerm(column, filter)
		if err != nil {
			return nil, nil, fmt.Errorf("filter %d: %w", i+1, err)
		}
		if date, ok := term.(time.Time); ok {
			year, month, day := date.Date()
			conditions = append(conditions, &automationExactDateExpr{
				column: columnRef(column), year: year, month: month, day: day,
			})
			continue
		}
		switch filter.FilterPredicate {
		case formula.PREDICATE_CONTAINS, formula.PREDICATE_NOT_CONTAIN:
			if column.Name == "" || !utf8.ValidString(column.Name) {
				return nil, nil, fmt.Errorf("filter %d: invalid SQL identifier %q", i+1, column.Name)
			}
			if column.Kind != sqltypes.KindString {
				return nil, nil, fmt.Errorf("filter %d: contains predicates require a string column", i+1)
			}
			conditions = append(conditions, &automationTextContainsExpr{
				column:  columnRef(column),
				term:    strings.ToLower(term.(string)),
				negated: filter.FilterPredicate == formula.PREDICATE_NOT_CONTAIN,
			})
			continue
		}
		conditions = append(conditions, map[string]any{
			"column_key": filter.ColumnKey, "filter_predicate": filter.FilterPredicate,
			"filter_term": term, "filter_term_modifier": filter.FilterTermModifier,
		})
	}

	conditionTable := &bm.Table{Id: table.Id, ColumnsByKey: byKey}
	var parts []ast.ExprNode
	appendSQLConditions := func(conditions []any) error {
		if len(conditions) == 0 {
			return nil
		}
		condition, params, err := formula.StrictFlatFilterToTableCondition(conditionTable, rule.FilterConjunction, conditions)
		if err != nil {
			return err
		}
		predicate, err := compileTablePredicate(table.Base.ID, table.Id, name, byName, condition, params)
		if err != nil {
			return err
		}
		parts = append(parts, predicate)
		return nil
	}

	// Compile contiguous SQL conditions together without reordering the predicates.
	start := 0
	for i, condition := range conditions {
		if predicate, ok := condition.(ast.ExprNode); ok {
			if err := appendSQLConditions(conditions[start:i]); err != nil {
				return nil, nil, err
			}
			parts = append(parts, predicate)
			start = i + 1
		}
	}
	if err := appendSQLConditions(conditions[start:]); err != nil {
		return nil, nil, err
	}
	predicate := parts[0]
	if len(parts) > 1 {
		op := ast.AndExprType
		if rule.FilterConjunction == "or" {
			op = ast.OrExprType
		}
		predicate = &ast.BoolExpr{BoolOp: op, Args: parts}
	}

	keys := make([]string, 0, len(byKey))
	seen := make(map[string]bool, len(byKey))
	predicate.Walk(func(node formulaAST.Walkable) bool {
		if expr, ok := node.(*ast.ColumnNameExpr); ok && !seen[expr.Key] {
			seen[expr.Key] = true
			keys = append(keys, expr.Key)
		}
		return true
	})
	return predicate, keys, nil
}

// automationExactDateExpr is bound to a single-table datetime column and evaluated outside the SQL planner.
type automationExactDateExpr struct {
	column ast.ColumnNameExpr
	year   int
	month  time.Month
	day    int
}

func (expr *automationExactDateExpr) Text() string {
	return fmt.Sprintf("%s matches local date %04d-%02d-%02d", expr.column.Text(), expr.year, expr.month, expr.day)
}

func (expr *automationExactDateExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, any, error) {
	_, value, _ := expr.column.Eval(row)
	t, ok := sqltypes.GetRealTime(value)
	if !ok {
		return sqltypes.KindBool, false, nil
	}
	// A local calendar day can start after midnight or last more than 24 hours.
	year, month, day := t.In(time.Local).Date()
	return sqltypes.KindBool, year == expr.year && month == expr.month && day == expr.day, nil
}

func (*automationExactDateExpr) Check(map[string]*ast.TableNameRef, map[string]sqltypes.Columns, map[string]ast.AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (*automationExactDateExpr) Translate(*formulaAST.TranslationInfo, *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, fmt.Errorf("exact_date automation predicate cannot be translated to SQL")
}

func (expr *automationExactDateExpr) Walk(walker formulaAST.Walker) {
	if walker(expr) {
		expr.column.Walk(walker)
	}
}

// automationTextContainsExpr matches a literal term without SQL wildcard semantics.
type automationTextContainsExpr struct {
	column  ast.ColumnNameExpr
	term    string
	negated bool
}

func (expr *automationTextContainsExpr) Text() string {
	op := "contains"
	if expr.negated {
		op = "does not contain"
	}
	return fmt.Sprintf("%s %s %q", expr.column.Text(), op, expr.term)
}

func (expr *automationTextContainsExpr) Eval(row sqltypes.SQLRow) (sqltypes.Kind, any, error) {
	_, value, _ := expr.column.Eval(row)
	// NULL is a non-match before applying negation.
	text, ok := value.(string)
	matched := ok && strings.Contains(strings.ToLower(text), expr.term)
	return sqltypes.KindBool, matched != expr.negated, nil
}

func (*automationTextContainsExpr) Check(map[string]*ast.TableNameRef, map[string]sqltypes.Columns, map[string]ast.AliasInfo) (sqltypes.Kind, sqltypes.Kind, error) {
	return sqltypes.KindBool, sqltypes.KindBool, nil
}

func (*automationTextContainsExpr) Translate(*formulaAST.TranslationInfo, *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, fmt.Errorf("contains automation predicate cannot be translated to SQL")
}

func (expr *automationTextContainsExpr) Walk(walker formulaAST.Walker) {
	if walker(expr) {
		expr.column.Walk(walker)
	}
}

func automationFilterTerm(column *sqltypes.Column, filter bm.AutomationFilter) (any, error) {
	predicate := filter.FilterPredicate
	empty := predicate == formula.PREDICATE_EMPTY || predicate == formula.PREDICATE_NOT_EMPTY
	var term any
	if len(filter.FilterTerm) != 0 {
		decoder := json.NewDecoder(bytes.NewReader(filter.FilterTerm))
		decoder.UseNumber()
		if err := decoder.Decode(&term); err != nil {
			return nil, fmt.Errorf("invalid filter_term: %w", err)
		}
	}

	switch column.Type {
	case formula.COLUMN_TEXT:
		if empty {
			return nil, nil
		}
		switch predicate {
		case formula.PREDICATE_IS, formula.PREDICATE_IS_NOT, formula.PREDICATE_CONTAINS, formula.PREDICATE_NOT_CONTAIN:
			if value, ok := term.(string); ok && value != "" {
				return value, nil
			}
			return nil, fmt.Errorf("filter_term must be a non-empty string")
		}
	case formula.COLUMN_INT64, formula.COLUMN_FLOAT32, formula.COLUMN_NUMBER:
		if empty {
			return nil, nil
		}
		switch predicate {
		case formula.PREDICATE_EQUAL, formula.PREDICATE_NOT_EQUAL, formula.PREDICATE_LESS, formula.PREDICATE_LESS_OR_EQUAL,
			formula.PREDICATE_GREATER, formula.PREDICATE_GREATER_OR_EQUAL:
			return automationNumericTerm(column.Type, term)
		}
	case formula.COLUMN_CHECKBOX:
		if predicate == formula.PREDICATE_IS {
			if value, ok := term.(bool); ok {
				return value, nil
			}
			return nil, fmt.Errorf("filter_term must be a boolean")
		}
	case formula.COLUMN_SINGLE_SELECT:
		if empty {
			return nil, nil
		}
		switch predicate {
		case formula.PREDICATE_IS, formula.PREDICATE_IS_NOT:
			id, ok := term.(string)
			if !ok || column.OptionsByKey[id] == "" {
				return nil, fmt.Errorf("filter_term must be an existing option ID")
			}
			return id, nil
		case formula.PREDICATE_IS_ANY_OF, formula.PREDICATE_IS_NONE_OF:
			ids, ok := term.([]any)
			if !ok || len(ids) == 0 {
				return nil, fmt.Errorf("filter_term must be a non-empty option ID array")
			}
			for _, item := range ids {
				if id, ok := item.(string); !ok || column.OptionsByKey[id] == "" {
					return nil, fmt.Errorf("filter_term must contain only existing option IDs")
				}
			}
			return ids, nil
		}
	case formula.COLUMN_DATE:
		if empty {
			return nil, nil
		}
		if predicate == formula.PREDICATE_IS && filter.FilterTermModifier == formula.FILTERTERM_EXACT_DATE {
			if value, ok := term.(string); ok && len(value) == len(time.DateOnly) {
				if date, err := time.Parse(time.DateOnly, value); err == nil {
					return date, nil
				}
			}
			return nil, fmt.Errorf("filter_term must be a date in YYYY-MM-DD format")
		}
		return nil, fmt.Errorf("datetime filter requires is with exact_date")
	default:
		return nil, fmt.Errorf("unsupported column type %q", column.Type)
	}
	return nil, fmt.Errorf("filter_predicate %q is not supported for %s", predicate, column.Type)
}

func automationNumericTerm(columnType string, term any) (any, error) {
	if columnType == formula.COLUMN_INT64 {
		if text, ok := term.(string); ok {
			if value, err := strconv.ParseInt(text, 10, 64); err == nil {
				return value, nil
			}
		}
		return nil, fmt.Errorf("filter_term must be a decimal int64 string")
	}

	bits := 64
	if columnType == formula.COLUMN_FLOAT32 {
		bits = 32
	}
	if number, ok := term.(json.Number); ok {
		if value, err := strconv.ParseFloat(string(number), bits); err == nil && !math.IsInf(value, 0) {
			if bits == 32 {
				return float32(value), nil
			}
			return value, nil
		}
	}
	return nil, fmt.Errorf("filter_term must be a finite %s JSON number", columnType)
}
