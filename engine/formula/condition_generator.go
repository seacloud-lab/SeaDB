package formula

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

type GenerateMode int

const (
	// GenTargetSQL generates SQL that conforms to the DuckDB syntax.
	GenTargetSQL = iota
	GenTargetFormula
	// GenDbSQL generates SQL that conforms to the sea-db syntax.
	GenDbSQL
)

const (
	COLUMN_TEXT                     = "text"
	COLUMN_IMAGE                    = "image"
	COLUMN_DATE                     = "datetime"
	COLUMN_LONG_TEXT                = "long-text"
	COLUMN_CHECKBOX                 = "bool"
	COLUMN_SINGLE_SELECT            = "single-select"
	COLUMN_MULTIPLE_SELECT          = "multiple-select"
	COLUMN_URL                      = "url"
	COLUMN_DURATION                 = "duration"
	COLUMN_NUMBER                   = "float64"
	COLUMN_FILE                     = "file"
	COLUMN_COLLABORATOR             = "collaborator"
	COLUMN_EMAIL                    = "email"
	COLUMN_FORMULA                  = "formula"
	COLUMN_CREATOR                  = "creator"
	COLUMN_LAST_MODIFIER            = "last-modifier"
	COLUMN_AUTO_NUMBER              = "auto-number"
	COLUMN_LINK                     = "link"
	COLUMN_CTIME                    = "ctime"
	COLUMN_MTIME                    = "mtime"
	COLUMN_LINK_FORMULA             = "link-formula"
	COLUMN_RATE                     = "rate"
	COLUMN_GEOLOCATION              = "geolocation"
	COLUMN_DIGITAL_SIGN             = "digital-sign"
	COLUMN_DEPARTMENT_SINGLE_SELECT = "department-single-select"

	PREDICATE_CONTAINS           = "contains"
	PREDICATE_NOT_CONTAIN        = "does_not_contain"
	PREDICATE_IS                 = "is"
	PREDICATE_IS_NOT             = "is_not"
	PREDICATE_EQUAL              = "equal"
	PREDICATE_NOT_EQUAL          = "not_equal"
	PREDICATE_LESS               = "less"
	PREDICATE_GREATER            = "greater"
	PREDICATE_LESS_OR_EQUAL      = "less_or_equal"
	PREDICATE_GREATER_OR_EQUAL   = "greater_or_equal"
	PREDICATE_EMPTY              = "is_empty"
	PREDICATE_NOT_EMPTY          = "is_not_empty"
	PREDICATE_IS_WITHIN          = "is_within"
	PREDICATE_IS_BEFORE          = "is_before"
	PREDICATE_IS_AFTER           = "is_after"
	PREDICATE_IS_ON_OR_BEFORE    = "is_on_or_before"
	PREDICATE_IS_ON_OR_AFTER     = "is_on_or_after"
	PREDICATE_HAS_ANY_OF         = "has_any_of"
	PREDICATE_HAS_ALL_OF         = "has_all_of"
	PREDICATE_HAS_NONE_OF        = "has_none_of"
	PREDICATE_IS_EXACTLY         = "is_exactly"
	PREDICATE_IS_ANY_OF          = "is_any_of"
	PREDICATE_IS_NONE_OF         = "is_none_of"
	PREDICATE_IS_CURRENT_USER_ID = "is_current_user_ID"
	PREDICATE_INLUCDE_ME         = "include_me"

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

	FORMULARESULT_NUMBER = "number"
	FORMULARESULT_STRING = "string"
	FORMULARESULT_DATE   = "date"
	FORMULARESULT_BOOL   = "bool"
	FORMULARESULT_ARRAY  = "array"
)

type PredicateIs interface {
	is() (string, error)
}

type PredicateIsNot interface {
	isNot() (string, error)
}

type PredicateContain interface {
	contains() (string, error)
}

type PredicateDoesNotContain interface {
	doesNotContain() (string, error)
}

type PredicateEqual interface {
	equal() (string, error)
}

type PredicateNotEqual interface {
	notEqual() (string, error)
}

type PredicateLess interface {
	less() (string, error)
}

type PredicateLessOrEqual interface {
	lessOrEqual() (string, error)
}

type PredicateGreat interface {
	greater() (string, error)
}

type PredicateGreaterOrEqual interface {
	greaterOrEqual() (string, error)
}

type PredicateIsEmpty interface {
	isEmpty() (string, error)
}

type PredicateIsNotEmpty interface {
	isNotEmpty() (string, error)
}

type PredicateIsOnOrAfter interface {
	isOnOrAfter() (string, error)
}

type PredicateIsAnyOf interface {
	isAnyOf() (string, error)
}

type PredicateIsNoneOf interface {
	isNoneOf() (string, error)
}

type PredicateIsOnOrBefore interface {
	isOnOrBefore() (string, error)
}

type PredicateHasNoneOf interface {
	hasNoneOf() (string, error)
}

type PredicateHasAnyOf interface {
	hasAnyOf() (string, error)
}

type PredicateHasAllOf interface {
	hasAllOf() (string, error)
}

type PredicateIsExactly interface {
	isExactly() (string, error)
}

type PredicateIsWithin interface {
	isWithin() (string, error)
}

type PredicateIsBefore interface {
	isBefore() (string, error)
}

type PredicateIsAfter interface {
	isAfter() (string, error)
}

type PredicateIsCurrentUser interface {
	isCurrentUser() (string, error)
}

type PredicateIncludeMe interface {
	includeMe() (string, error)
}

type CommonColumn struct {
	tableID    string
	column     *sqltypes.Column
	filterTerm interface{}
	mode       GenerateMode
	info       *parser.TranslationInfo
}

func (c *CommonColumn) Translate() (string, error) {
	if c.info == nil {
		return fmt.Sprintf("%q.%q", c.tableID, c.column.Key), nil
	}
	expr, ok := c.info.Formulas[c.tableID+"."+c.column.Key]
	if !ok {
		return fmt.Sprintf("%q.%q", c.tableID, c.column.Key), nil
	}
	var buf bytes.Buffer
	_, err := expr.Translate(c.info, &buf)
	if err != nil {
		return "", fmt.Errorf("failed to translate expression %v: %w", expr.Text(), err)
	}
	return buf.String(), nil
}

// In Our formula there are three transfer symbols are allowed
// 1. A string in double quotes,we allow backslash with double quotes to denote a literal double quote just like this \",
// it will be identified as ". Notice: single quote escape is not required, but we allow this usage: \',
// it will be treated as a single quote.
//
// 2. A string in single quotes,we allow backslash with single quotes to denote a literal single quote just like this \',
// it will be identified as '. Notice: double quote escape is not required, but we allow this usage: \".
// it will be treated as a double quota.
//
// 3. We allow two consecutive backslashes represent the backslash itself, just like \\, it will be identified as \
func escapeInputStr(s interface{}) interface{} {
	if str, ok := s.(string); ok {
		str = strings.ReplaceAll(str, `\`, `\\`)
		str = strings.ReplaceAll(str, "'", `\'`)
		return str
	}
	return s
}

func escapeDBString(value any) any {
	if text, ok := value.(string); ok {
		return strings.ReplaceAll(text, "'", "''")
	}
	return value
}

func newCommonColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *CommonColumn {
	return &CommonColumn{tableID, col, filterTerm, mode, info}
}

type TextColumn struct {
	CommonColumn
}

func newTextColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *TextColumn {
	return &TextColumn{CommonColumn{tableID, col, filterTerm, mode, info}}
}

func (c *TextColumn) contains() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		v := escapeInputStr(c.filterTerm)
		v = regexp.QuoteMeta(v.(string))
		return fmt.Sprintf("ilike('%s','%%%s%%')", escapeInputStr(c.column.Name), v), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` ilike '%%%s%%'", c.column.Name, escapeDBString(c.filterTerm)), nil
	}
	return fmt.Sprintf("\"%s\".\"%s\" ilike '%%%s%%'", c.tableID, c.column.Key, c.filterTerm), nil
}

func (c *TextColumn) doesNotContain() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		v := escapeInputStr(c.filterTerm)
		v = regexp.QuoteMeta(v.(string))
		return fmt.Sprintf("notilike('%s','%%%s%%')", escapeInputStr(c.column.Name), v), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` not ilike '%%%s%%'", c.column.Name, escapeDBString(c.filterTerm)), nil
	}
	return fmt.Sprintf("(\"%s\".\"%s\" is null or \"%s\".\"%s\" not ilike '%%%s%%')", c.tableID, c.column.Key, c.tableID, c.column.Key, c.filterTerm), nil
}

func (c *TextColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = '%s'", escapeInputStr(c.column.Name), escapeInputStr(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` = '%s'", c.column.Name, escapeDBString(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s = '%s'", col, c.filterTerm), nil
}

func (c *TextColumn) isNot() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> '%s'", escapeInputStr(c.column.Name), escapeInputStr(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <> '%s'", c.column.Name, escapeDBString(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("(%s is null or %s <> '%s')", col, col, c.filterTerm), nil
}

func (c *TextColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *TextColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

func (c *TextColumn) isCurrentUser() (string, error) {
	return "", nil
}

type GeoColumn struct {
	CommonColumn
}

func newGeoColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *GeoColumn {
	return &GeoColumn{CommonColumn{tableID, col, filterTerm, mode, info}}
}

func (c *GeoColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = '%s'", escapeInputStr(c.column.Name), escapeInputStr(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("DISPLAYGEO(`%s`) = '%s'", c.column.Name, escapeInputStr(c.filterTerm)), nil
	}

	return "", nil
}

func (c *GeoColumn) isNot() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> '%s'", escapeInputStr(c.column.Name), escapeInputStr(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("DISPLAYGEO(`%s`) <> '%s'", c.column.Name, escapeInputStr(c.filterTerm)), nil
	}

	return "", nil
}

func (c *GeoColumn) contains() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		v := escapeInputStr(c.filterTerm)
		v = regexp.QuoteMeta(v.(string))
		return fmt.Sprintf("ilike('%s','%%%s%%')", escapeInputStr(c.column.Name), v), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("DISPLAYGEO(`%s`) ilike '%%%s%%'", c.column.Name, c.filterTerm), nil
	}

	return "", nil
}

func (c *GeoColumn) doesNotContain() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		v := escapeInputStr(c.filterTerm)
		v = regexp.QuoteMeta(v.(string))
		return fmt.Sprintf("notilike('%s','%%%s%%')", escapeInputStr(c.column.Name), v), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("DISPLAYGEO(`%s`) not ilike '%%%s%%'", c.column.Name, c.filterTerm), nil
	}

	return "", nil
}

func (c *GeoColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *GeoColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

type NumColumn struct {
	CommonColumn
}

func newNumColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *NumColumn {
	return &NumColumn{CommonColumn{tableID, col, filterTerm, mode, info}}
}

func (c *NumColumn) equal() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = %s", escapeInputStr(c.column.Name), strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` = %s", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s = %s", col, strTerm), nil
}

func (c *NumColumn) greater() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} > %s", escapeInputStr(c.column.Name), strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` > %s", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s > %s", col, strTerm), nil
}

func (c *NumColumn) greaterOrEqual() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} >= %s", escapeInputStr(c.column.Name), strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` >= %s", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s >= %s", col, strTerm), nil
}

func (c *NumColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *NumColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

func (c *NumColumn) less() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(isempty('%s') = false,{%s} < %s)", n, n, strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` < %v", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null and %s < %s", col, col, strTerm), nil
}

func (c *NumColumn) lessOrEqual() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(isempty('%s') = false,{%s} <= %v)", n, n, strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <= %s", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null and %s <= %v", col, col, strTerm), nil
}

func (c *NumColumn) notEqual() (string, error) {
	strTerm, err := c.formatFloatTerm()
	if err != nil {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> %v", escapeInputStr(c.column.Name), strTerm), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <> %v", c.column.Name, strTerm), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("(%s is null or %s <> %v )", col, col, strTerm), nil
}

func (c *NumColumn) formatFloatTerm() (string, error) {
	term, ok := c.filterTerm.(float64)
	if !ok {
		return "", errors.New("filterTerm type not allow")
	}
	if c.mode == GenDbSQL {
		if math.Abs(term) >= 1<<63 {
			// Sea-db lexes digits without a fraction or exponent as int64.
			return strconv.FormatFloat(term, 'e', -1, 64), nil
		}
		if math.Trunc(term) == term {
			return strconv.FormatInt(int64(term), 10), nil
		}
	}
	return strconv.FormatFloat(term, 'f', -1, 64), nil
}

type DurationColumn struct {
	NumColumn
}

func newDurationColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *DurationColumn {
	return &DurationColumn{NumColumn{CommonColumn{tableID, col, filterTerm, mode, info}}}
}

type selectColumn struct {
	CommonColumn
	optionNameStr string
	optionIdStr   string
}

func (c *selectColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *selectColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

func (c *selectColumn) hasNoneOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasnoneof('%s',%s)", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` has none of (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	if c.column.Type == "single-select" {
		return fmt.Sprintf("NOT list_aggregate([%s =  x for x in [%s]], 'max') Or %s IS NULL",
			col, c.optionIdStr, col), nil
	} else {
		return fmt.Sprintf("NOT list_aggregate([list_contains(%s, x) for x in [%s]], 'max') Or %s IS NULL",
			col, c.optionIdStr, col), nil
	}
}

func (c *selectColumn) hasAnyOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasanyof('%s',%s)", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	if c.column.Type == "single-select" {
		return fmt.Sprintf("list_aggregate([%s =  x for x in [%s]], 'max')", col, c.optionIdStr), nil
	} else {
		return fmt.Sprintf("list_aggregate([list_contains(%s, x) for x in [%s]], 'max')", col, c.optionIdStr), nil
	}
}

func (c *selectColumn) hasAllOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasallof('%s',%s)", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` has all of (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	if c.column.Type == "single-select" {
		return fmt.Sprintf("[%s] @> [%s]", col, c.optionIdStr), nil
	} else {
		return fmt.Sprintf("%s @> [%s]", col, c.optionIdStr), nil
	}
}

func (c *selectColumn) isExactly() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isexactly('%s',%s)", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is exactly (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	if c.column.Type == "single-select" {
		return fmt.Sprintf("list_sort([%s]) = list_sort([%s])", col, c.optionIdStr), nil
	} else {
		return fmt.Sprintf("list_sort(%s) = list_sort([%s])", col, c.optionIdStr), nil
	}
}

type SingleSelectColumn struct {
	selectColumn
}

func newSingleSelectColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *SingleSelectColumn {
	_, data := col.RealColumnTypeAndData()
	optionData, _ := data.(map[string]any)
	optionNames, optionIds := getOptionNameAndId(optionData, filterTerm, mode)
	optionNameStr := strings.Join(optionNames, ", ")
	optionIdStr := strings.Join(optionIds, ", ")
	return &SingleSelectColumn{selectColumn{CommonColumn{tableID, col, filterTerm, mode, info}, optionNameStr, optionIdStr}}
}

func (c *SingleSelectColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = %s", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` = %s", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s = %s", col, c.optionIdStr), nil
}

func (c *SingleSelectColumn) isNot() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> %s", escapeInputStr(c.column.Name), c.optionNameStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <> %s", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("(%s is null or %s <> %s)", col, col, c.optionIdStr), nil
}

func (c *SingleSelectColumn) isAnyOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isanyof('%s',%s)", escapeInputStr(c.column.Name), c.optionIdStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s in (%s)", col, c.optionIdStr), nil
}

func (c *SingleSelectColumn) isNoneOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isnoneof('%s',%s)", escapeInputStr(c.column.Name), c.optionIdStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` not in (%s)", c.column.Name, c.optionNameStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("(%s is null or %s not in (%s))", col, col, c.optionIdStr), nil
}

type MultipleSelectColumn struct {
	selectColumn
}

func newMultipleSelectColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *MultipleSelectColumn {
	_, data := col.RealColumnTypeAndData()
	optionData, _ := data.(map[string]any)
	optionNames, optionIds := getOptionNameAndId(optionData, filterTerm, mode)
	optionNameStr := strings.Join(optionNames, ", ")
	optionIdStr := strings.Join(optionIds, ", ")
	return &MultipleSelectColumn{selectColumn{CommonColumn{tableID, col, filterTerm, mode, info}, optionNameStr, optionIdStr}}
}

type DateColumn struct {
	CommonColumn
	filterTermModifier string
}

func newDateColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, filterTermModifier string, mode GenerateMode, info *parser.TranslationInfo) *DateColumn {
	return &DateColumn{CommonColumn{tableID, col, filterTerm, mode, info}, filterTermModifier}
}

func (c *DateColumn) otherDate() (time.Time, time.Time, error) {
	filterTermModifier := c.filterTermModifier

	today := time.Now()

	switch filterTermModifier {
	case FILTERTERM_TODAY:
		return today, time.Time{}, nil
	case FILTERTERM_TOMORROW:
		return today.AddDate(0, 0, 1), time.Time{}, nil
	case FILTERTERM_YESTERDAY:
		return today.AddDate(0, 0, -1), time.Time{}, nil
	case FILTERTERM_ONE_WEEK_AGO:
		return today.AddDate(0, 0, -7), time.Time{}, nil
	case FILTERTERM_ONE_WEEK_FROM_NOW:
		return today.AddDate(0, 0, 7), time.Time{}, nil
	case FILTERTERM_ONE_MONTH_AGO:
		return parser.DateAdd(today, 0, -1, 0), time.Time{}, nil
	case FILTERTERM_ONE_MONTH_FROM_NOW:
		return parser.DateAdd(today, 0, 1, 0), time.Time{}, nil
	case FILTERTERM_NUMBER_OF_DAYS_AGO:
		agoDays, ok := c.filterTerm.(float64)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("filterTerm type not allow")
		}
		return today.AddDate(0, 0, -int(agoDays)), time.Time{}, nil
	case FILTERTERM_NUMBER_OF_DAYS_FROM_NOW:
		afterDays, ok := c.filterTerm.(float64)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("filterTerm type not allow")
		}
		return today.AddDate(0, 0, int(afterDays)), time.Time{}, nil
	case FILTERTERM_EXACT_DATE:
		filterTerm, ok := c.filterTerm.(string)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("filterTerm type not allow")
		}
		t, err := time.Parse("2006-01-02", filterTerm)
		if err != nil {
			return time.Time{}, time.Time{}, err
		}
		return t, time.Time{}, nil
	case FILTERTERM_THE_PAST_WEEK:
		offset := int(time.Monday - today.Weekday())
		if offset > 0 {
			offset = -6
		}
		startDate := today.AddDate(0, 0, offset-7)
		endDate := startDate.AddDate(0, 0, 7)
		return startDate, endDate, nil
	case FILTERTERM_THIS_WEEK:
		offset := int(time.Monday - today.Weekday())
		if offset > 0 {
			offset = -6
		}
		startDate := today.AddDate(0, 0, offset)
		endDate := startDate.AddDate(0, 0, 7)
		return startDate, endDate, nil
	case FILTERTERM_THE_NEXT_WEEK:
		offset := int(time.Monday - today.Weekday())
		if offset > 0 {
			offset = -6
		}
		startDate := today.AddDate(0, 0, offset+7)
		endDate := startDate.AddDate(0, 0, 7)
		return startDate, endDate, nil
	case FILTERTERM_THE_PAST_MONTH:
		firstDay := time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, time.Local)
		startDate := firstDay.AddDate(0, -1, 0)
		endDate := firstDay
		return startDate, endDate, nil
	case FILTERTERM_THIS_MONTH:
		firstDay := time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, time.Local)
		endDate := firstDay.AddDate(0, 1, 0)
		return firstDay, endDate, nil
	case FILTERTERM_THE_NEXT_MONTH:
		firstDay := time.Date(today.Year(), today.Month(), 1, 0, 0, 0, 0, time.Local)
		startDate := firstDay.AddDate(0, 1, 0)
		endDate := startDate.AddDate(0, 1, 0)
		return startDate, endDate, nil
	case FILTERTERM_THE_PAST_YEAR:
		startDate := time.Date(today.Year()-1, 1, 1, 0, 0, 0, 0, time.Local)
		endDate := time.Date(today.Year(), 1, 1, 0, 0, 0, 0, time.Local)
		return startDate, endDate, nil
	case FILTERTERM_THIS_YEAR:
		startDate := time.Date(today.Year(), 1, 1, 0, 0, 0, 0, time.Local)
		endDate := time.Date(today.Year()+1, 1, 1, 0, 0, 0, 0, time.Local)
		return startDate, endDate, nil
	case FILTERTERM_THE_NEXT_YEAR:
		startDate := time.Date(today.Year()+1, 1, 1, 0, 0, 0, 0, time.Local)
		endDate := time.Date(today.Year()+2, 1, 1, 0, 0, 0, 0, time.Local)
		return startDate, endDate, nil
	case FILTERTERM_THE_NEXT_NUMBERS_OF_DAYS:
		nextDays, ok := c.filterTerm.(float64)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("filterTerm type not allow")
		}
		return today, today.AddDate(0, 0, int(nextDays)), nil
	case FILTERTERM_THE_PAST_NUMBERS_OF_DAYS:
		pastDays, ok := c.filterTerm.(float64)
		if !ok {
			return time.Time{}, time.Time{}, errors.New("filterTerm type not allow")
		}
		return today.AddDate(0, 0, -int(pastDays)), today, nil
	}
	return time.Time{}, time.Time{}, nil
}

func (c *DateColumn) is() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	start, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}
	nextDate := start.AddDate(0, 0, 1).Format("2006-01-02")
	targetDate := start.Format("2006-01-02")
	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(dateDif('%s',{%s}) >= 0,dateDif('%s', {%s}) < 0)", targetDate, n, nextDate, n), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("(`%s` >= '%s' and `%s` < '%s')", c.column.Name, targetDate, c.column.Name, nextDate), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s >= '%s' and %s < '%s'", col, targetDate, col, nextDate), nil
}

func (c *DateColumn) isNot() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	targetDate, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}
	startDate := targetDate.Format("2006-01-02")
	endDate := targetDate.AddDate(0, 0, 1).Format("2006-01-02")

	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("or(dateDif('%s',{%s}) >= 0, dateDif('%s',{%s}) < 0)", endDate, n, startDate, n), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("(`%s` >= '%s' or `%s` < '%s')", c.column.Name, endDate, c.column.Name, startDate), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(" %s >= '%s' or %s < '%s'", col, endDate, col, startDate), nil
}

func (c *DateColumn) isBefore() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	targetDate, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}

	if c.mode == GenTargetFormula {
		return fmt.Sprintf("dateDif('%s',{%s}) < 0", targetDate.Format("2006-01-02"), escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` < '%s'", c.column.Name, targetDate.Format("2006-01-02")), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s < '%s'", col, targetDate.Format("2006-01-02")), nil
}

func (c *DateColumn) isAfter() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	targetDate, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}
	endDate := targetDate.AddDate(0, 0, 1).Format("2006-01-02")
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("dateDif('%s',{%s}) >= 0", endDate, escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` > '%s'", c.column.Name, targetDate.Format("2006-01-02")), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s > '%s'", col, targetDate.Format("2006-01-02")), nil
}

func (c *DateColumn) isOnOrBefore() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	targetDate, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}
	endDate := targetDate.AddDate(0, 0, 1).Format("2006-01-02")
	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(dateDif('%s',{%s}) < 0, isempty('%s') = false)", endDate, n,
			n), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <= '%s'", c.column.Name, targetDate.Format("2006-01-02")), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s <= '%s' and %s is not null", col, targetDate.Format("2006-01-02"),
		col), nil
}

func (c *DateColumn) isOnOrAfter() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	targetDate, _, err := c.otherDate()
	if err != nil {
		return "", nil
	}

	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(dateDif('%s',{%s}) >= 0, isempty('%s') = false)", targetDate.Format("2006-01-02"), n,
			n), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` >= '%s'", c.column.Name, targetDate.Format("2006-01-02")), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s >= '%s' and %s is not null", col, targetDate.Format("2006-01-02"),
		col), nil
}

func (c *DateColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *DateColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

func (c *DateColumn) isWithin() (string, error) {
	if c.isNeedFilterTerm() && !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	start, end, err := c.otherDate()
	if err != nil {
		return "", nil
	}

	startDate := start.Format("2006-01-02")
	endDate := end.Format("2006-01-02")
	if c.mode == GenTargetFormula {
		n := escapeInputStr(c.column.Name)
		return fmt.Sprintf("and(isempty('%s') = false, dateDif('%s',{%s}) >= 0, dateDif('%s',{%s}) < 0)", n, startDate, n,
			endDate, n), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("(`%s` >= '%s' and `%s` < '%s')",
			c.column.Name, startDate, c.column.Name, endDate), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s >= '%s' and %s < '%s'", col, startDate,
		col, endDate), nil
}

func (c *DateColumn) isNeedFilterTerm() bool {
	switch c.filterTermModifier {
	case FILTERTERM_NUMBER_OF_DAYS_AGO, FILTERTERM_NUMBER_OF_DAYS_FROM_NOW,
		FILTERTERM_THE_NEXT_NUMBERS_OF_DAYS, FILTERTERM_THE_PAST_NUMBERS_OF_DAYS,
		FILTERTERM_EXACT_DATE:
		return true
	default:
		return false
	}
}

type CheckBoxColumn struct {
	CommonColumn
}

func newCheckBoxColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *CheckBoxColumn {
	return &CheckBoxColumn{CommonColumn{tableID, col, filterTerm, mode, info}}
}

func (c *CheckBoxColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	n := escapeInputStr(c.column.Name)
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	switch v := c.filterTerm.(type) {
	case bool:
		if !v {
			if c.mode == GenTargetFormula {
				return fmt.Sprintf("or({%s} = %v, isempty('%s') = true)", n, c.filterTerm, n), nil
			} else if c.mode == GenDbSQL {
				return fmt.Sprintf("(`%s` = %v or `%s` is null)", n, c.filterTerm, n), nil
			}
			return fmt.Sprintf("%s = '%v' or %s is null", col, c.filterTerm, col), nil
		} else {
			if c.mode == GenTargetFormula {
				return fmt.Sprintf("{%s} = %v", n, c.filterTerm), nil
			} else if c.mode == GenDbSQL {
				return fmt.Sprintf("`%s` = %v", n, c.filterTerm), nil
			}
			return fmt.Sprintf("%s = %v", col, c.filterTerm), nil
		}
	default:
		if c.mode == GenTargetFormula {
			return fmt.Sprintf("or({%s} = %v, isempty('%s') = true)", n, c.filterTerm, n), nil
		} else if c.mode == GenDbSQL {
			return fmt.Sprintf("(`%s` = %v or `%s` is null )", n, c.filterTerm, n), nil
		}
		return fmt.Sprintf("%s = '%v' or %s is null", col, c.filterTerm, col), nil
	}

}

type CollaboratorColumn struct {
	CommonColumn
	curUserId string
}

func newCollaboratorColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo, userId string) *CollaboratorColumn {
	return &CollaboratorColumn{CommonColumn{tableID, col, filterTerm, mode, info}, userId}
}

func (c *CollaboratorColumn) genCollaboratorSliceQuoteStr() string {
	filter := make([]string, 0)
	filterTermSlice := c.filterTerm.([]interface{})
	for _, v := range filterTermSlice {
		str := fmt.Sprintf("'%v'", escapeInputStr(v))
		filter = append(filter, str)
	}
	return strings.Join(filter, ", ")
}

func (c *CollaboratorColumn) hasNoneOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	collaboratorStr := c.genCollaboratorSliceQuoteStr()
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasnoneof('%s',%s)", escapeInputStr(c.column.Name), collaboratorStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` has none of (%s)", c.column.Name, collaboratorStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("NOT list_aggregate([list_contains(%s, x) for x in [%s]], 'max') Or list_aggregate([list_contains(%s, x) for x in [%s]], 'max') IS NULL", col, collaboratorStr, col, collaboratorStr), nil
}

func (c *CollaboratorColumn) hasAnyOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	collaboratorStr := c.genCollaboratorSliceQuoteStr()
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasanyof('%s',%s)", escapeInputStr(c.column.Name), collaboratorStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in (%s)", c.column.Name, collaboratorStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("list_aggregate([list_contains(%s, x) for x in [%s]], 'max')", col, collaboratorStr), nil
}

func (c *CollaboratorColumn) hasAllOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	collaboratorStr := c.genCollaboratorSliceQuoteStr()
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasallof('%s',%s)", escapeInputStr(c.column.Name), collaboratorStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` has all of (%s)", c.column.Name, collaboratorStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s @> [%s]", col, collaboratorStr), nil
}

func (c *CollaboratorColumn) isExactly() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	collaboratorStr := c.genCollaboratorSliceQuoteStr()
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isexactly('%s',%s)", escapeInputStr(c.column.Name), collaboratorStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is exactly (%s)", c.column.Name, collaboratorStr), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("list_sort(%s) = list_sort([%s])", col, collaboratorStr), nil
}

func (c *CollaboratorColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *CollaboratorColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

func (c *CollaboratorColumn) includeMe() (string, error) {
	if c.curUserId == "" {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasanyof('%s','%s')", escapeInputStr(c.column.Name), escapeInputStr(c.curUserId)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in ('%s')", c.column.Name, escapeInputStr(c.curUserId)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("list_aggregate([list_contains(%s, x) for x in ['%s']], 'max')", col, escapeInputStr(c.curUserId)), nil
}

type CreatorColumn struct {
	// CreatorColumn needs to support more filter types when it is used as lookup column,
	// and at this point, the filter types it supports are the same as the Collaborator column
	// So it is directly inherited from CollaboratorColumn
	CollaboratorColumn
}

func newCreatorColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo, userId string) *CreatorColumn {
	return &CreatorColumn{CollaboratorColumn{CommonColumn{tableID, col, filterTerm, mode, info}, userId}}
}

func (c *CreatorColumn) contains() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasanyof('%s',%s)", escapeInputStr(c.column.Name), filterTermToQuote(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in (%s)", c.column.Name, filterTermToQuote(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s in (%s)", col, filterTermToQuote(c.filterTerm)), nil
}

func (c *CreatorColumn) doesNotContain() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("hasnoneof('%s',%s)", escapeInputStr(c.column.Name), filterTermToQuote(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` not in (%s)", c.column.Name, filterTermToQuote(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s not in (%s)", col, filterTermToQuote(c.filterTerm)), nil
}

func (c *CreatorColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = %s", escapeInputStr(c.column.Name), filterTermToQuote(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` = %s", c.column.Name, filterTermToQuote(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s = %s", col, filterTermToQuote(c.filterTerm)), nil
}

func (c *CreatorColumn) isNot() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> %s", escapeInputStr(c.column.Name), filterTermToQuote(c.filterTerm)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <> %s", c.column.Name, filterTermToQuote(c.filterTerm)), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("(%s is null or %s <> %s)", col, col, filterTermToQuote(c.filterTerm)), nil
}

type FileColumn struct {
	CommonColumn
}

func newFileColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo) *FileColumn {
	return &FileColumn{CommonColumn{tableID, col, filterTerm, mode, info}}
}

func (c *FileColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is null", col), nil
}

func (c *FileColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	col, err := c.Translate()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s is not null", col), nil
}

type DepartmentSingleSelectColumn struct {
	CommonColumn
	userDepartmentIdsMap map[string][]int
}

func (c *DepartmentSingleSelectColumn) isNot() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	if c.filterTerm == "current_user_department" {
		idsStr := c.genCurrentUserDepartmentSliceQuoteStr()
		if c.mode == GenTargetFormula {
			return fmt.Sprintf("isnoneof('%s',%s)", escapeInputStr(c.column.Name), idsStr), nil
		} else if c.mode == GenDbSQL {
			return fmt.Sprintf("`%s` not in (%s)", c.column.Name, idsStr), nil
		}
		return "", nil
	}
	if c.filterTerm == "current_user_department_and_sub" {
		idsStr := c.genCurrentUserDepartmentAndSubSliceQuoteStr()
		if c.mode == GenTargetFormula {
			return fmt.Sprintf("isnoneof('%s',%s)", escapeInputStr(c.column.Name), idsStr), nil
		} else if c.mode == GenDbSQL {
			return fmt.Sprintf("`%s` not in (%s)", c.column.Name, idsStr), nil
		}
		return "", nil
	}

	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} <> %s", escapeInputStr(c.column.Name), c.getFilterTermIds()), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` <> %s", c.column.Name, c.getFilterTermIds()), nil
	}
	return "", nil
}

func (c *DepartmentSingleSelectColumn) genCurrentUserDepartmentSliceQuoteStr() string {
	ids := c.userDepartmentIdsMap["current_user_department_ids"]
	strs := make([]string, len(ids))
	for i, v := range ids {
		strs[i] = fmt.Sprintf("%v", escapeInputStr(v))

	}
	return strings.Join(strs, ", ")
}

func (c *DepartmentSingleSelectColumn) genCurrentUserDepartmentAndSubSliceQuoteStr() string {
	ids := c.userDepartmentIdsMap["current_user_department_and_sub_ids"]
	strs := make([]string, len(ids))
	for i, v := range ids {
		strs[i] = fmt.Sprintf("%v", escapeInputStr(v))

	}
	return strings.Join(strs, ", ")
}

func (c *DepartmentSingleSelectColumn) getFilterTermIds() string {
	var strTerms []string
	switch v := c.filterTerm.(type) {
	case float64:
		strTerms = append(strTerms, strconv.FormatFloat(v, 'f', -1, 64))
	case string:
		strTerms = append(strTerms, v)
	case []interface{}:
		for _, val := range v {
			strTerms = append(strTerms, fmt.Sprintf("%v", val))
		}
	}
	return strings.Join(strTerms, ", ")
}

func (c *DepartmentSingleSelectColumn) is() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}

	if c.filterTerm == "current_user_department" {
		idsStr := c.genCurrentUserDepartmentSliceQuoteStr()
		if c.mode == GenTargetFormula {
			return fmt.Sprintf("isanyof('%s',%s)", escapeInputStr(c.column.Name), idsStr), nil
		} else if c.mode == GenDbSQL {
			return fmt.Sprintf("`%s` in (%s)", c.column.Name, idsStr), nil
		}
		return "", nil
	}
	if c.filterTerm == "current_user_department_and_sub" {
		idsStr := c.genCurrentUserDepartmentAndSubSliceQuoteStr()
		if c.mode == GenTargetFormula {
			return fmt.Sprintf("isanyof('%s',%s)", escapeInputStr(c.column.Name), idsStr), nil
		} else if c.mode == GenDbSQL {
			return fmt.Sprintf("`%s` in (%s)", c.column.Name, idsStr), nil
		}
		return "", nil
	}

	if c.mode == GenTargetFormula {
		return fmt.Sprintf("{%s} = %s", escapeInputStr(c.column.Name), c.getFilterTermIds()), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` = %s", c.column.Name, c.getFilterTermIds()), nil
	}
	return "", nil
}

func (c *DepartmentSingleSelectColumn) isAnyOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	filterTermStr := c.getFilterTermIds()
	if strings.Contains(filterTermStr, "current_user_department_and_sub") {
		idsStr := c.genCurrentUserDepartmentAndSubSliceQuoteStr()
		filterTermStr = strings.ReplaceAll(filterTermStr, "current_user_department_and_sub", idsStr)
	} else if strings.Contains(filterTermStr, "current_user_department") {
		idsStr := c.genCurrentUserDepartmentSliceQuoteStr()
		filterTermStr = strings.ReplaceAll(filterTermStr, "current_user_department", idsStr)
	}

	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isanyof('%s',%s)", escapeInputStr(c.column.Name), filterTermStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` in (%s)", c.column.Name, filterTermStr), nil
	}
	return "", nil
}

func (c *DepartmentSingleSelectColumn) isNoneOf() (string, error) {
	if !checkFilterTermEmpty(c.filterTerm) {
		return "", nil
	}
	filterTermStr := c.getFilterTermIds()
	if strings.Contains(filterTermStr, "current_user_department_and_sub") {
		idsStr := c.genCurrentUserDepartmentAndSubSliceQuoteStr()
		filterTermStr = strings.ReplaceAll(filterTermStr, "current_user_department_and_sub", idsStr)
	} else if strings.Contains(filterTermStr, "current_user_department") {
		idsStr := c.genCurrentUserDepartmentSliceQuoteStr()
		filterTermStr = strings.ReplaceAll(filterTermStr, "current_user_department", idsStr)
	}

	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isnoneof('%s',%s)", escapeInputStr(c.column.Name), filterTermStr), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` not in (%s)", c.column.Name, filterTermStr), nil
	}
	return "", nil
}

func (c *DepartmentSingleSelectColumn) isEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = true", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is null", c.column.Name), nil
	}
	return "", nil
}

func (c *DepartmentSingleSelectColumn) isNotEmpty() (string, error) {
	if c.mode == GenTargetFormula {
		return fmt.Sprintf("isempty('%s') = false", escapeInputStr(c.column.Name)), nil
	} else if c.mode == GenDbSQL {
		return fmt.Sprintf("`%s` is not null", c.column.Name), nil
	}
	return "", nil
}

func newDepartmentSingleSelectColumn(tableID string, col *sqltypes.Column, filterTerm interface{}, mode GenerateMode, info *parser.TranslationInfo, userDepartmentIdsMap map[string][]int) *DepartmentSingleSelectColumn {
	return &DepartmentSingleSelectColumn{CommonColumn{tableID, col, filterTerm, mode, info}, userDepartmentIdsMap}
}

func GetFilterStringList(kvBase *bm.Base, conditionTableID string, conditions []interface{}, mode GenerateMode, info *parser.TranslationInfo, user *utils.UserInfo) ([]string, error) {
	table, err := kvBase.GetTableByID(conditionTableID, false, nil)
	if err != nil {
		return nil, err
	}
	return getFilterStringList(table, conditions, mode, info, user)
}

func getFilterStringList(table *bm.Table, conditions []any, mode GenerateMode, info *parser.TranslationInfo, user *utils.UserInfo) ([]string, error) {
	filterStringList := make([]string, 0)
	var userId string
	var userDepartmentMap map[string][]int
	if user != nil {
		userId = user.UserName
	}
	if userDepartmentMap == nil {
		userDepartmentMap = make(map[string][]int)
	}

	for _, cond := range conditions {
		condition, ok := cond.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("filter condition must be an object")
		}
		predicate := getStringValue(condition["filter_predicate"])
		columnKey := getStringValue(condition["column_key"])
		filterColumn := table.ColumnsByKey[columnKey]
		if filterColumn == nil {
			return nil, fmt.Errorf("can not get column %s from table %s", columnKey, table.Id)
		}
		filterColumn = filterColumn.Copy()

		c := genConditionColumn(filterColumn.Type, table.Base, table.Id, filterColumn, condition, mode, info, userId, userDepartmentMap)
		filterString, err := genFilterCondition(predicate, c)
		if err != nil {
			return nil, fmt.Errorf("failed to generate filter condition: %v", err)
		}
		if filterString != "" {
			filterStringList = append(filterStringList, filterString)
		}
	}
	return filterStringList, nil
}

func GenFormulaCondition(kvBase *bm.Base, conditionTableID, filterConj string, conditions []interface{}, user *utils.UserInfo) (string, error) {
	if filterConj == "" {
		filterConj = "AND"
	}
	filterStringList, err := GetFilterStringList(kvBase, conditionTableID, conditions, GenTargetFormula, nil, user)
	if err != nil {
		return "", err
	}

	if len(filterStringList) == 0 {
		return "", nil
	} else if len(filterStringList) == 1 {
		return filterStringList[0], nil
	}

	if strings.ToLower(filterConj) == "or" {
		return fmt.Sprintf("or(%s)", strings.Join(filterStringList, ",")), nil
	} else {
		return fmt.Sprintf("and(%s)", strings.Join(filterStringList, ",")), nil
	}
}

func FilterToDbSql(kvBase *bm.Base, tableID string, hiddenColumns, sorts []interface{}, skipLimit bool, start, limit int, conditions []interface{}, filterConj string, user *utils.UserInfo) (string, error) {
	tb, err := kvBase.GetTableByID(tableID, false, nil)
	if err != nil {
		return "", fmt.Errorf("table not exists: %w", err)
	}

	condStr, err := FilterToConditionStr(filterConj, conditions, kvBase, tableID, user)
	if err != nil {
		return "", err
	}
	cases := make([]string, 0, 4)
	if len(hiddenColumns) == 0 {
		cases = append(cases, fmt.Sprintf("SELECT * FROM `%s`", tb.Name))
	} else {
		columnNames := make([]string, 0, len(tb.Columns))
		hiddenMap := make(map[string]struct{})
		for _, c := range hiddenColumns {
			if id, ok := c.(string); ok {
				hiddenMap[id] = struct{}{}
			}
		}
		for _, col := range tb.Columns {
			if _, ok := hiddenMap[col.Key]; ok {
				continue
			}
			columnNames = append(columnNames, fmt.Sprintf("`%s`", col.Name))
		}
		cases = append(cases, fmt.Sprintf("SELECT %s FROM `%s`", strings.Join(columnNames, ","), tb.Name))
	}

	if condStr != "" {
		cases = append(cases, fmt.Sprintf("WHERE %s", condStr))
	}
	if len(sorts) > 0 {
		sortCols := make([]string, len(sorts))
		for i, sort := range sorts {
			if data, ok := sort.(map[string]interface{}); ok {
				var name string
				key, _ := data["column_key"].(string)
				if col, ok := tb.ColumnsByKey[key]; ok {
					name = col.Name
				}
				asc := false
				if v, ok := data["sort_type"].(string); ok && v == "up" {
					asc = true
				}
				if asc {
					sortCols[i] = fmt.Sprintf("`%s` ASC", name)
				} else {
					sortCols[i] = fmt.Sprintf("`%s` DESC", name)
				}
			}
		}
		cases = append(cases, fmt.Sprintf("ORDER BY %s", strings.Join(sortCols, ", ")))
	}

	if !skipLimit {
		if limit <= 0 || limit >= 1000 {
			limit = 1000
		}
		if start < 0 {
			start = 0
		}
		limitCase := fmt.Sprintf("LIMIT %d, %d", start, limit)
		cases = append(cases, limitCase)
	}

	return strings.Join(cases, " "), nil
}

func FilterToConditionStr(filterConj string, conditions []interface{}, kvBase *bm.Base, tableID string, user *utils.UserInfo) (string, error) {
	table, err := kvBase.GetTableByID(tableID, false, nil)
	if err != nil {
		return "", err
	}
	return FilterToTableCondition(table, filterConj, conditions, user)
}

// FilterToTableCondition generates a DB SQL predicate using resolved table metadata.
func FilterToTableCondition(table *bm.Table, filterConj string, conditions []any, user *utils.UserInfo) (string, error) {
	var condStr string
	filterConjunction := fmt.Sprintf(" %s ", filterConj)

	if len(conditions) > 0 {
		// A malformed first element is reported by getFilterStringList below.
		cond, _ := conditions[0].(map[string]any)
		if _, ok := cond["filters"]; ok {
			// there are sub filters
			subCondStr := make([]string, 0, len(conditions))
			for _, c := range conditions {
				subCondition, _ := c.(map[string]any)
				subFilters, _ := subCondition["filters"].([]any)
				subFilterStringList, err := getFilterStringList(table, subFilters, GenDbSQL, nil, user)
				if err != nil {
					return "", err
				}
				subFilterConjunction, _ := subCondition["filter_conjunction"].(string)
				subFilterConjunction = strings.TrimSpace(subFilterConjunction)
				if len(subFilterStringList) > 1 && !strings.EqualFold(subFilterConjunction, "and") && !strings.EqualFold(subFilterConjunction, "or") {
					return "", fmt.Errorf("invalid filter_conjunction: %q", subFilterConjunction)
				}
				subCondStr = append(subCondStr, "("+strings.Join(subFilterStringList, " "+subFilterConjunction+" ")+")")
			}
			condStr = strings.Join(subCondStr, filterConjunction)
		} else {
			// no sub filter
			filterStringList, err := getFilterStringList(table, conditions, GenDbSQL, nil, user)
			if err != nil {
				return "", err
			}
			condStr = strings.Join(filterStringList, filterConjunction)
		}
	}
	return condStr, nil
}

func genConditionColumn(conditionColType string, kvBase *bm.Base, tableID string, filterColumn *sqltypes.Column, condition map[string]interface{}, mode GenerateMode, info *parser.TranslationInfo, userId string, userDepartmentIds map[string][]int) interface{} {
	filterTerm := condition["filter_term"]

	switch conditionColType {
	case COLUMN_DATE, COLUMN_CTIME, COLUMN_MTIME:
		filterTermModifier := getStringValue(condition["filter_term_modifier"])
		return newDateColumn(tableID, filterColumn, filterTerm, filterTermModifier, mode, info)
	case COLUMN_CHECKBOX:
		return newCheckBoxColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_SINGLE_SELECT:
		return newSingleSelectColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_MULTIPLE_SELECT:
		return newMultipleSelectColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_CREATOR, COLUMN_LAST_MODIFIER:
		return newCreatorColumn(tableID, filterColumn, filterTerm, mode, info, userId)
	case COLUMN_COLLABORATOR:
		return newCollaboratorColumn(tableID, filterColumn, filterTerm, mode, info, userId)
	case COLUMN_DURATION:
		return newDurationColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_NUMBER, COLUMN_RATE, "int64", "float32":
		return newNumColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_FILE, COLUMN_IMAGE, COLUMN_DIGITAL_SIGN:
		return newFileColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_TEXT, COLUMN_LONG_TEXT, COLUMN_URL, COLUMN_AUTO_NUMBER, COLUMN_EMAIL, FORMULARESULT_STRING:
		return newTextColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_FORMULA, COLUMN_LINK_FORMULA:
		// formula column should generate condition with result_type
		conditionMap, _ := filterColumn.Data.(map[string]interface{})
		if resultType, ok := conditionMap["result_type"].(string); ok {
			// use result type directly,
			// if the formula is {link.column}, the result_type should be 'array', other case can handle it.
			return genConditionColumn(resultType, kvBase, tableID, filterColumn, condition, mode, info, userId, userDepartmentIds)
		}
		// invalid formula column without result_type
		return newCommonColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_LINK, FORMULARESULT_ARRAY:
		conditionType, conditionData := filterColumn.RealColumnTypeAndData()
		filterColumn.Data = conditionData
		return genConditionColumn(conditionType, kvBase, tableID, filterColumn, condition, mode, info, userId, userDepartmentIds)
	case COLUMN_GEOLOCATION:
		return newGeoColumn(tableID, filterColumn, filterTerm, mode, info)
	case COLUMN_DEPARTMENT_SINGLE_SELECT:
		return newDepartmentSingleSelectColumn(tableID, filterColumn, filterTerm, mode, info, userDepartmentIds)
	default:
		return newCommonColumn(tableID, filterColumn, filterTerm, mode, info)
	}
}

func genFilterCondition(predicateType string, predicate interface{}) (string, error) {
	var err error
	result := ""
	// sometimes view's filter contains the predicate,
	// but the filter_term is empty, in this case, we return empty condition.
	switch predicateType {
	case PREDICATE_CONTAINS:
		if p, ok := predicate.(PredicateContain); ok {
			result, err = p.contains()
		}
	case PREDICATE_NOT_CONTAIN:
		if p, ok := predicate.(PredicateDoesNotContain); ok {
			result, err = p.doesNotContain()
		}
	case PREDICATE_IS:
		if p, ok := predicate.(PredicateIs); ok {
			result, err = p.is()
		}
	case PREDICATE_IS_NOT:
		if p, ok := predicate.(PredicateIsNot); ok {
			result, err = p.isNot()
		}
	case PREDICATE_EQUAL:
		if p, ok := predicate.(PredicateEqual); ok {
			result, err = p.equal()
		}
	case PREDICATE_NOT_EQUAL:
		if p, ok := predicate.(PredicateNotEqual); ok {
			result, err = p.notEqual()
		}
	case PREDICATE_LESS:
		if p, ok := predicate.(PredicateLess); ok {
			result, err = p.less()
		}
	case PREDICATE_GREATER:
		if p, ok := predicate.(PredicateGreat); ok {
			result, err = p.greater()
		}
	case PREDICATE_LESS_OR_EQUAL:
		if p, ok := predicate.(PredicateLessOrEqual); ok {
			result, err = p.lessOrEqual()
		}
	case PREDICATE_GREATER_OR_EQUAL:
		if p, ok := predicate.(PredicateGreaterOrEqual); ok {
			result, err = p.greaterOrEqual()
		}
	case PREDICATE_EMPTY:
		if p, ok := predicate.(PredicateIsEmpty); ok {
			result, err = p.isEmpty()
		}
	case PREDICATE_NOT_EMPTY:
		if p, ok := predicate.(PredicateIsNotEmpty); ok {
			result, err = p.isNotEmpty()
		}
	case PREDICATE_IS_WITHIN:
		if p, ok := predicate.(PredicateIsWithin); ok {
			result, err = p.isWithin()
		}
	case PREDICATE_IS_BEFORE:
		if p, ok := predicate.(PredicateIsBefore); ok {
			result, err = p.isBefore()
		}
	case PREDICATE_IS_AFTER:
		if p, ok := predicate.(PredicateIsAfter); ok {
			result, err = p.isAfter()
		}
	case PREDICATE_IS_ON_OR_BEFORE:
		if p, ok := predicate.(PredicateIsOnOrBefore); ok {
			result, err = p.isOnOrBefore()
		}
	case PREDICATE_IS_ON_OR_AFTER:
		if p, ok := predicate.(PredicateIsOnOrAfter); ok {
			result, err = p.isOnOrAfter()
		}
	case PREDICATE_HAS_ANY_OF:
		if p, ok := predicate.(PredicateHasAnyOf); ok {
			result, err = p.hasAnyOf()
		}
	case PREDICATE_HAS_ALL_OF:
		if p, ok := predicate.(PredicateHasAllOf); ok {
			result, err = p.hasAllOf()
		}
	case PREDICATE_HAS_NONE_OF:
		if p, ok := predicate.(PredicateHasNoneOf); ok {
			result, err = p.hasNoneOf()
		}
	case PREDICATE_IS_EXACTLY:
		if p, ok := predicate.(PredicateIsExactly); ok {
			result, err = p.isExactly()
		}
	case PREDICATE_IS_ANY_OF:
		if p, ok := predicate.(PredicateIsAnyOf); ok {
			result, err = p.isAnyOf()
		}
	case PREDICATE_IS_NONE_OF:
		if p, ok := predicate.(PredicateIsNoneOf); ok {
			result, err = p.isNoneOf()
		}
	case PREDICATE_IS_CURRENT_USER_ID:
		if p, ok := predicate.(PredicateIsCurrentUser); ok {
			result, err = p.isCurrentUser()
		}
	case PREDICATE_INLUCDE_ME:
		if p, ok := predicate.(PredicateIncludeMe); ok {
			result, err = p.includeMe()
		}
	default:
		err = fmt.Errorf("unexpected predicate type %v", predicateType)
	}

	return result, err
}

func checkFilterTermEmpty(term interface{}) bool {
	if term == nil {
		return false
	}
	switch x := term.(type) {
	case string:
		return x != ""
	case []interface{}:
		return len(x) > 0
	default:
		return true
	}
}

func getStringValue(t interface{}) string {
	if value, ok := t.(string); ok {
		return value
	}
	return ""
}

func getOptionNameAndId(data map[string]interface{}, v interface{}, mode GenerateMode) ([]string, []string) {
	optionMap := sqltypes.OptionIDNameMapFromData(data)
	var optionNames []string
	var optionIds []string
	appendOption := func(id string, escape bool) {
		name := optionMap[id]
		if mode == GenDbSQL {
			name = escapeDBString(name).(string)
		} else if escape {
			name = escapeInputStr(name).(string)
		}
		optionNames = append(optionNames, "'"+name+"'")
		optionIds = append(optionIds, "'"+id+"'")
	}
	switch res := v.(type) {
	case float64:
		appendOption(strconv.FormatFloat(res, 'f', -1, 64), false)
	case string:
		appendOption(res, true)
	case []interface{}:
		for _, val := range res {
			appendOption(fmt.Sprintf("%v", val), false)
		}
	}
	return optionNames, optionIds
}

func filterTermToQuote(term interface{}) string {
	var strTerms []string
	switch v := term.(type) {
	case float64:
		strTerms = append(strTerms, "'"+strconv.FormatFloat(v, 'f', -1, 64)+"'")
	case string:
		strTerms = append(strTerms, "'"+v+"'")
	case []interface{}:
		for _, val := range v {
			strTerms = append(strTerms, fmt.Sprintf("'%v'", val))
		}
	}
	return strings.Join(strTerms, ", ")
}
