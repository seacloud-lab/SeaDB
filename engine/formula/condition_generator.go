package formula

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

const (
	COLUMN_TEXT            = "text"
	COLUMN_DATE            = "datetime"
	COLUMN_CHECKBOX        = "bool"
	COLUMN_SINGLE_SELECT   = "single-select"
	COLUMN_MULTIPLE_SELECT = "multiple-select"
	COLUMN_NUMBER          = "float64"
	COLUMN_INT64           = "int64"
	COLUMN_FLOAT32         = "float32"
	COLUMN_LIST            = "list"

	PREDICATE_CONTAINS         = "contains"
	PREDICATE_NOT_CONTAIN      = "does_not_contain"
	PREDICATE_IS               = "is"
	PREDICATE_IS_NOT           = "is_not"
	PREDICATE_EQUAL            = "equal"
	PREDICATE_NOT_EQUAL        = "not_equal"
	PREDICATE_LESS             = "less"
	PREDICATE_GREATER          = "greater"
	PREDICATE_LESS_OR_EQUAL    = "less_or_equal"
	PREDICATE_GREATER_OR_EQUAL = "greater_or_equal"
	PREDICATE_EMPTY            = "is_empty"
	PREDICATE_NOT_EMPTY        = "is_not_empty"
	PREDICATE_IS_WITHIN        = "is_within"
	PREDICATE_IS_BEFORE        = "is_before"
	PREDICATE_IS_AFTER         = "is_after"
	PREDICATE_IS_ON_OR_BEFORE  = "is_on_or_before"
	PREDICATE_IS_ON_OR_AFTER   = "is_on_or_after"
	PREDICATE_HAS_ANY_OF       = "has_any_of"
	PREDICATE_HAS_ALL_OF       = "has_all_of"
	PREDICATE_HAS_NONE_OF      = "has_none_of"
	PREDICATE_IS_EXACTLY       = "is_exactly"
	PREDICATE_IS_ANY_OF        = "is_any_of"
	PREDICATE_IS_NONE_OF       = "is_none_of"

	FILTERTERM_TODAY                    = "today"
	FILTERTERM_TOMORROW                 = "tomorrow"
	FILTERTERM_YESTERDAY                = "yesterday"
	FILTERTERM_ONE_WEEK_AGO             = "one_week_ago"
	FILTERTERM_ONE_WEEK_FROM_NOW        = "one_week_from_now"
	FILTERTERM_ONE_MONTH_AGO            = "one_month_ago"
	FILTERTERM_ONE_MONTH_FROM_NOW       = "one_month_from_now"
	FILTERTERM_NUMBER_OF_DAYS_AGO       = "number_of_days_ago"
	FILTERTERM_NUMBER_OF_DAYS_FROM_NOW  = "number_of_days_from_now"
	FILTERTERM_EXACT_DATE               = "exact_date"
	FILTERTERM_THE_PAST_WEEK            = "the_past_week"
	FILTERTERM_THE_PAST_MONTH           = "the_past_month"
	FILTERTERM_THE_PAST_YEAR            = "the_past_year"
	FILTERTERM_THE_NEXT_WEEK            = "the_next_week"
	FILTERTERM_THE_NEXT_MONTH           = "the_next_month"
	FILTERTERM_THE_NEXT_YEAR            = "the_next_year"
	FILTERTERM_THE_NEXT_NUMBERS_OF_DAYS = "the_next_numbers_of_days"
	FILTERTERM_THE_PAST_NUMBERS_OF_DAYS = "the_past_numbers_of_days"
	FILTERTERM_THIS_WEEK                = "this_week"
	FILTERTERM_THIS_MONTH               = "this_month"
	FILTERTERM_THIS_YEAR                = "this_year"

	FORMULARESULT_NUMBER = "float64"
	FORMULARESULT_STRING = "string"
	FORMULARESULT_DATE   = "datetime"
	FORMULARESULT_BOOL   = "bool"
	FORMULARESULT_ARRAY  = "array"
)

func FilterToDbSql(kvBase *bm.Base, tableID string, hiddenColumns, sorts []any, skipLimit bool, start, limit int, conditions []any, filterConj string) (string, []any, error) {
	table, err := kvBase.GetTableByID(tableID, false, nil)
	if err != nil {
		return "", nil, fmt.Errorf("table not exists: %w", err)
	}
	tableName, err := quoteFilterIdentifier(table.Name)
	if err != nil {
		return "", nil, err
	}
	condition, params, err := FilterToTableCondition(table, filterConj, conditions)
	if err != nil {
		return "", nil, err
	}

	fields := "*"
	if len(hiddenColumns) > 0 {
		hidden := make(map[string]bool, len(hiddenColumns))
		for _, c := range hiddenColumns {
			if key, ok := c.(string); ok {
				hidden[key] = true
			}
		}
		names := make([]string, 0, len(table.Columns))
		for _, col := range table.Columns {
			if hidden[col.Key] {
				continue
			}
			name, err := quoteFilterIdentifier(col.Name)
			if err != nil {
				return "", nil, err
			}
			names = append(names, name)
		}
		fields = strings.Join(names, ",")
	}
	parts := []string{"SELECT", fields, "FROM", tableName}
	if condition != "" {
		parts = append(parts, "WHERE", condition)
	}
	if len(sorts) > 0 {
		sortCols := make([]string, 0, len(sorts))
		for _, sort := range sorts {
			data, ok := sort.(map[string]any)
			if !ok {
				return "", nil, fmt.Errorf("sort must be an object")
			}
			key, _ := data["column_key"].(string)
			col := table.ColumnsByKey[key]
			if col == nil {
				return "", nil, fmt.Errorf("can not get column %s from table %s", key, table.Id)
			}
			name, err := quoteFilterIdentifier(col.Name)
			if err != nil {
				return "", nil, err
			}
			direction := " DESC"
			if data["sort_type"] == "up" {
				direction = " ASC"
			}
			sortCols = append(sortCols, name+direction)
		}
		parts = append(parts, "ORDER BY", strings.Join(sortCols, ", "))
	}
	if !skipLimit {
		if limit <= 0 || limit >= 1000 {
			limit = 1000
		}
		parts = append(parts, fmt.Sprintf("LIMIT %d, %d", max(start, 0), limit))
	}
	return strings.Join(parts, " "), params, nil
}

// FilterToTableCondition generates a SeaDB SQL predicate and its parameters.
func FilterToTableCondition(table *bm.Table, conjunction string, conditions []any) (string, []any, error) {
	if len(conditions) == 0 {
		return "", nil, nil
	}
	first, _ := conditions[0].(map[string]any)
	if _, grouped := first["filters"]; !grouped {
		return filterConditionList(table, conjunction, conditions, false)
	}

	var parts []string
	var params []any
	for i, entry := range conditions {
		group, _ := entry.(map[string]any)
		filters, ok := group["filters"].([]any)
		if !ok {
			return "", nil, fmt.Errorf("filter group filters must be an array")
		}
		groupConjunction, _ := group["filter_conjunction"].(string)
		part, values, err := filterConditionList(table, groupConjunction, filters, false)
		if err != nil {
			return "", nil, err
		}
		if part == "" {
			return "", nil, fmt.Errorf("filter group %d has no predicates", i+1)
		}
		parts = append(parts, "("+part+")")
		params = append(params, values...)
	}
	condition, err := joinFilterConditions(parts, conjunction)
	return condition, params, err
}

// StrictFlatFilterToTableCondition rejects conditions that would otherwise be omitted.
func StrictFlatFilterToTableCondition(table *bm.Table, conjunction string, conditions []any) (string, []any, error) {
	return filterConditionList(table, conjunction, conditions, true)
}

func filterConditionList(table *bm.Table, conjunction string, conditions []any, strict bool) (string, []any, error) {
	var parts []string
	var params []any
	for i, entry := range conditions {
		condition, ok := entry.(map[string]any)
		if !ok {
			return "", nil, fmt.Errorf("filter condition must be an object")
		}
		key, _ := condition["column_key"].(string)
		column := table.ColumnsByKey[key]
		if column == nil {
			return "", nil, fmt.Errorf("can not get column %s from table %s", key, table.Id)
		}
		part, values, err := filterCondition(column, condition)
		if err != nil {
			return "", nil, err
		}
		if part == "" {
			if strict {
				return "", nil, fmt.Errorf("filter %d did not generate a predicate", i+1)
			}
			continue
		}
		parts = append(parts, part)
		params = append(params, values...)
	}
	condition, err := joinFilterConditions(parts, conjunction)
	return condition, params, err
}

func joinFilterConditions(parts []string, conjunction string) (string, error) {
	switch len(parts) {
	case 0:
		return "", nil
	case 1:
		return parts[0], nil
	}
	conjunction = strings.TrimSpace(conjunction)
	switch {
	case strings.EqualFold(conjunction, "and"):
		return strings.Join(parts, " AND "), nil
	case strings.EqualFold(conjunction, "or"):
		return strings.Join(parts, " OR "), nil
	default:
		return "", fmt.Errorf("invalid filter_conjunction: %q", conjunction)
	}
}

func quoteFilterIdentifier(name string) (string, error) {
	// SQL has no empty quoted identifier, and the lexer replaces invalid UTF-8
	// in identifiers that contain doubled backticks.
	if name == "" || !utf8.ValidString(name) {
		return "", fmt.Errorf("invalid SQL identifier: %q", name)
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`", nil
}

func filterCondition(column *sqltypes.Column, condition map[string]any) (string, []any, error) {
	predicate, _ := condition["filter_predicate"].(string)
	switch predicate {
	case PREDICATE_CONTAINS, PREDICATE_NOT_CONTAIN, PREDICATE_IS, PREDICATE_IS_NOT,
		PREDICATE_EQUAL, PREDICATE_NOT_EQUAL, PREDICATE_LESS, PREDICATE_GREATER,
		PREDICATE_LESS_OR_EQUAL, PREDICATE_GREATER_OR_EQUAL, PREDICATE_EMPTY, PREDICATE_NOT_EMPTY,
		PREDICATE_IS_WITHIN, PREDICATE_IS_BEFORE, PREDICATE_IS_AFTER, PREDICATE_IS_ON_OR_BEFORE,
		PREDICATE_IS_ON_OR_AFTER, PREDICATE_HAS_ANY_OF, PREDICATE_HAS_ALL_OF, PREDICATE_HAS_NONE_OF,
		PREDICATE_IS_EXACTLY, PREDICATE_IS_ANY_OF, PREDICATE_IS_NONE_OF:
	default:
		return "", nil, fmt.Errorf("unexpected predicate type %s", predicate)
	}

	name, err := quoteFilterIdentifier(column.Name)
	if err != nil {
		return "", nil, err
	}
	if predicate == PREDICATE_EMPTY || predicate == PREDICATE_NOT_EMPTY {
		switch column.Type {
		case COLUMN_TEXT, COLUMN_DATE, COLUMN_NUMBER, COLUMN_INT64, COLUMN_FLOAT32,
			COLUMN_SINGLE_SELECT, COLUMN_MULTIPLE_SELECT, COLUMN_LIST:
			if predicate == PREDICATE_EMPTY {
				return name + " IS NULL", nil, nil
			}
			return name + " IS NOT NULL", nil, nil
		}
		return "", nil, nil
	}

	term := condition["filter_term"]
	if column.Type == COLUMN_DATE {
		modifier, _ := condition["filter_term_modifier"].(string)
		return dateFilterCondition(name, predicate, modifier, term)
	}
	if !filterTermPresent(term) {
		return "", nil, nil
	}

	switch column.Type {
	case COLUMN_TEXT:
		text := fmt.Sprint(term)
		switch predicate {
		case PREDICATE_IS:
			return name + " = ?", []any{text}, nil
		case PREDICATE_IS_NOT:
			return name + " <> ?", []any{text}, nil
		case PREDICATE_CONTAINS:
			return name + " ILIKE ?", []any{"%" + text + "%"}, nil
		case PREDICATE_NOT_CONTAIN:
			return name + " NOT ILIKE ?", []any{"%" + text + "%"}, nil
		}
	case COLUMN_NUMBER, COLUMN_INT64, COLUMN_FLOAT32:
		var op string
		switch predicate {
		case PREDICATE_EQUAL:
			op = "="
		case PREDICATE_NOT_EQUAL:
			op = "<>"
		case PREDICATE_LESS:
			op = "<"
		case PREDICATE_GREATER:
			op = ">"
		case PREDICATE_LESS_OR_EQUAL:
			op = "<="
		case PREDICATE_GREATER_OR_EQUAL:
			op = ">="
		default:
			return "", nil, nil
		}
		if value := numericFilterTerm(column.Type, term); value != nil {
			return name + " " + op + " ?", []any{value}, nil
		}
	case COLUMN_CHECKBOX:
		if predicate == PREDICATE_IS {
			if term == true {
				return name + " = ?", []any{term}, nil
			}
			return "(" + name + " = ? OR " + name + " IS NULL)", []any{term}, nil
		}
	case COLUMN_SINGLE_SELECT, COLUMN_MULTIPLE_SELECT, COLUMN_LIST:
		return multiValueFilterCondition(column, name, predicate, term)
	}
	return "", nil, nil
}

func filterTermPresent(term any) bool {
	switch value := term.(type) {
	case nil:
		return false
	case string:
		return value != ""
	case []any:
		return len(value) > 0
	default:
		return true
	}
}

func numericFilterTerm(columnType string, term any) any {
	if columnType == COLUMN_INT64 {
		if number, ok := term.(int64); ok {
			return number
		}
	}
	number, ok := sqltypes.ToFloat64(term)
	if !ok {
		return nil
	}
	// A stored float32 widens to a different float64 than the decimal term, so
	// compare at column precision unless narrowing overflows a finite term.
	if columnType == COLUMN_FLOAT32 {
		narrowed, _ := sqltypes.ToFloat32(term)
		if !math.IsInf(float64(narrowed), 0) || math.IsInf(number, 0) {
			return narrowed
		}
	}
	return term
}

func multiValueFilterCondition(column *sqltypes.Column, name, predicate string, term any) (string, []any, error) {
	var op string
	switch predicate {
	case PREDICATE_HAS_ANY_OF:
		op = "IN"
	case PREDICATE_HAS_ALL_OF:
		op = "HAS ALL OF"
	case PREDICATE_HAS_NONE_OF:
		op = "HAS NONE OF"
	case PREDICATE_IS_EXACTLY:
		op = "IS EXACTLY"
	case PREDICATE_IS_ANY_OF, PREDICATE_IS_NONE_OF, PREDICATE_IS, PREDICATE_IS_NOT:
		if column.Type != COLUMN_SINGLE_SELECT {
			return "", nil, nil
		}
		switch predicate {
		case PREDICATE_IS_ANY_OF:
			op = "IN"
		case PREDICATE_IS_NONE_OF:
			op = "NOT IN"
		case PREDICATE_IS:
			op = "="
		case PREDICATE_IS_NOT:
			op = "<>"
		}
	default:
		return "", nil, nil
	}

	var params []any
	if column.Type == COLUMN_LIST {
		items, ok := term.([]any)
		if !ok {
			items = []any{term}
		}
		for _, item := range items {
			value := listFilterTerm(column.ElmtKind, item)
			if value == nil {
				return "", nil, fmt.Errorf("filter predicate %s does not support list term type %T", predicate, item)
			}
			params = append(params, value)
		}
	} else {
		options := column.OptionIDNameMap()
		switch value := term.(type) {
		case string:
			params = append(params, options[value])
		case float64:
			params = append(params, options[strconv.FormatFloat(value, 'f', -1, 64)])
		case []any:
			for _, item := range value {
				params = append(params, options[fmt.Sprint(item)])
			}
		default:
			return "", nil, fmt.Errorf("filter predicate %s does not support option term type %T", predicate, term)
		}
	}
	if op == "=" || op == "<>" {
		if len(params) != 1 {
			return "", nil, fmt.Errorf("filter predicate %s requires one option", predicate)
		}
		return name + " " + op + " ?", params, nil
	}
	placeholders := strings.Repeat("?, ", len(params)-1) + "?"
	return name + " " + op + " (" + placeholders + ")", params, nil
}

// listFilterTerm returns nil for a term that cannot be compared with the list elements.
// Datetime elements take strings, which the SELECT check parses.
func listFilterTerm(kind sqltypes.Kind, term any) any {
	switch kind {
	case sqltypes.KindString, sqltypes.KindTime:
		if text, ok := term.(string); ok {
			return text
		}
	case sqltypes.KindBool:
		if flag, ok := term.(bool); ok {
			return flag
		}
	case sqltypes.KindFloat32:
		return numericFilterTerm(COLUMN_FLOAT32, term)
	case sqltypes.KindFloat64, sqltypes.KindInt:
		return numericFilterTerm(COLUMN_NUMBER, term)
	}
	return nil
}

func dateFilterCondition(name, predicate, modifier string, term any) (string, []any, error) {
	switch predicate {
	case PREDICATE_IS, PREDICATE_IS_NOT, PREDICATE_IS_WITHIN, PREDICATE_IS_BEFORE, PREDICATE_IS_AFTER,
		PREDICATE_IS_ON_OR_BEFORE, PREDICATE_IS_ON_OR_AFTER:
	default:
		return "", nil, nil
	}
	start, end, ok := filterDateRange(modifier, term)
	if !ok {
		return "", nil, nil
	}
	const dateFormat = "2006-01-02"
	startDate := start.Format(dateFormat)
	switch predicate {
	case PREDICATE_IS:
		return "(" + name + " >= ? AND " + name + " < ?)", []any{startDate, start.AddDate(0, 0, 1).Format(dateFormat)}, nil
	case PREDICATE_IS_NOT:
		return "(" + name + " >= ? OR " + name + " < ?)", []any{start.AddDate(0, 0, 1).Format(dateFormat), startDate}, nil
	case PREDICATE_IS_WITHIN:
		return "(" + name + " >= ? AND " + name + " < ?)", []any{startDate, end.Format(dateFormat)}, nil
	case PREDICATE_IS_BEFORE:
		return name + " < ?", []any{startDate}, nil
	case PREDICATE_IS_AFTER:
		return name + " > ?", []any{startDate}, nil
	case PREDICATE_IS_ON_OR_BEFORE:
		return name + " <= ?", []any{startDate}, nil
	case PREDICATE_IS_ON_OR_AFTER:
		return name + " >= ?", []any{startDate}, nil
	}
	return "", nil, nil
}

func filterDateRange(modifier string, term any) (start, end time.Time, ok bool) {
	today := time.Now()
	switch modifier {
	case FILTERTERM_TODAY:
		return today, end, true
	case FILTERTERM_TOMORROW:
		return today.AddDate(0, 0, 1), end, true
	case FILTERTERM_YESTERDAY:
		return today.AddDate(0, 0, -1), end, true
	case FILTERTERM_ONE_WEEK_AGO:
		return today.AddDate(0, 0, -7), end, true
	case FILTERTERM_ONE_WEEK_FROM_NOW:
		return today.AddDate(0, 0, 7), end, true
	case FILTERTERM_ONE_MONTH_AGO:
		return parser.DateAdd(today, 0, -1, 0), end, true
	case FILTERTERM_ONE_MONTH_FROM_NOW:
		return parser.DateAdd(today, 0, 1, 0), end, true
	case FILTERTERM_NUMBER_OF_DAYS_AGO, FILTERTERM_NUMBER_OF_DAYS_FROM_NOW,
		FILTERTERM_THE_NEXT_NUMBERS_OF_DAYS, FILTERTERM_THE_PAST_NUMBERS_OF_DAYS:
		days, ok := term.(float64)
		if !ok {
			return start, end, false
		}
		switch modifier {
		case FILTERTERM_NUMBER_OF_DAYS_AGO:
			return today.AddDate(0, 0, -int(days)), end, true
		case FILTERTERM_NUMBER_OF_DAYS_FROM_NOW:
			return today.AddDate(0, 0, int(days)), end, true
		case FILTERTERM_THE_NEXT_NUMBERS_OF_DAYS:
			return today, today.AddDate(0, 0, int(days)), true
		default:
			return today.AddDate(0, 0, -int(days)), today, true
		}
	case FILTERTERM_EXACT_DATE:
		text, ok := term.(string)
		if !ok {
			return start, end, false
		}
		date, err := time.Parse("2006-01-02", text)
		return date, end, err == nil
	case FILTERTERM_THE_PAST_WEEK, FILTERTERM_THIS_WEEK, FILTERTERM_THE_NEXT_WEEK:
		offset := int(time.Monday - today.Weekday())
		if offset > 0 {
			offset = -6
		}
		if modifier == FILTERTERM_THE_PAST_WEEK {
			offset -= 7
		} else if modifier == FILTERTERM_THE_NEXT_WEEK {
			offset += 7
		}
		start = today.AddDate(0, 0, offset)
		return start, start.AddDate(0, 0, 7), true
	case FILTERTERM_THE_PAST_MONTH, FILTERTERM_THIS_MONTH, FILTERTERM_THE_NEXT_MONTH:
		start = time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, time.Local)
		if modifier == FILTERTERM_THE_PAST_MONTH {
			start = start.AddDate(0, -1, 0)
		} else if modifier == FILTERTERM_THE_NEXT_MONTH {
			start = start.AddDate(0, 1, 0)
		}
		return start, start.AddDate(0, 1, 0), true
	case FILTERTERM_THE_PAST_YEAR, FILTERTERM_THIS_YEAR, FILTERTERM_THE_NEXT_YEAR:
		year := today.Year()
		if modifier == FILTERTERM_THE_PAST_YEAR {
			year--
		} else if modifier == FILTERTERM_THE_NEXT_YEAR {
			year++
		}
		start = time.Date(year, 1, 1, 0, 0, 0, 0, time.Local)
		return start, start.AddDate(1, 0, 0), true
	}
	return start, end, true
}
