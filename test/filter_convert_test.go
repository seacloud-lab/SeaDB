package test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/seafileltd/dtable-db/engine/execute"
	"github.com/seafileltd/dtable-db/engine/formula"
	parser2 "github.com/seafileltd/dtable-db/engine/formula/parser"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	"github.com/seafileltd/dtable-db/engine/parser/ast"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"
)

var _testuser = &utils.UserInfo{
	UserName: "c6580a35560244bb9678c70bcdb55df5@auth.local",
	UserDepartmentMap: map[string][]int{
		"current_user_department_ids":         {1},
		"current_user_department_and_sub_ids": {1, 2},
	},
}

func TestFilterConvert(t *testing.T) {
	data, err := os.ReadFile("testdata/filter.json")
	if err != nil {
		t.Errorf("failed to read file: %s", err)
		t.FailNow()
	}
	const uuid = "56847e13-0d14-4b5a-a449-32cfcddfc876"
	err = bm.SetBase(uuid, data)
	if err != nil {
		t.Errorf("failed to set base: %s", err)
		t.FailNow()
	}
	_ = os.Mkdir(fmt.Sprintf("testdata/data/%s", uuid), os.ModePerm)
	base, err := bm.GetBase(uuid, false)
	if err != nil {
		t.Errorf("failed to get base: %s", err)
		t.FailNow()
	}
	defer base.Close(false)

	testFilter(t, base)
}

type filterCase struct {
	name        string
	filter      string
	want        []string
	skipDuck    bool // some cases are not supported with duckDB
	skipFormula bool // some cases are not supported with formula, like sub filters
}

func testFilter(t *testing.T, base *bm.Base) {
	// some test case like: "within this year" "within last year" depends on the current time,
	// so we mock time.Now, so as not to affect the test results.
	p := gomonkey.ApplyFunc(time.Now, func() time.Time {
		s := "2024-06-15T11:43:00Z"
		val, _ := time.Parse(time.RFC3339, s)
		return val
	})
	defer func() {
		p.Reset()
	}()
	testCases := []filterCase{
		{
			name:   "text contains",
			filter: `[{"column_key":"qs12","filter_predicate":"contains","filter_term":"T"}]`,
			want:   []string{"A", "B"},
		},
		{
			name:   "text empty contains",
			filter: `[{"column_key":"qs12","filter_predicate":"contains","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "text not contains",
			filter: `[{"column_key":"qs12","filter_predicate":"does_not_contain","filter_term":"T"}]`,
			want:   []string{"C", "D"},
		},
		{
			name:   "text empty not contains",
			filter: `[{"column_key":"qs12","filter_predicate":"does_not_contain","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "text is",
			filter: `[{"column_key":"qs12","filter_predicate":"is","filter_term":"T2"}]`,
			want:   []string{"B"},
		},
		{
			name:   "text empty is",
			filter: `[{"column_key":"qs12","filter_predicate":"is","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "text is not",
			filter: `[{"column_key":"qs12","filter_predicate":"is_not","filter_term":"T2"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "text empty is not",
			filter: `[{"column_key":"qs12","filter_predicate":"is_not","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "text is empty",
			filter: `[{"column_key":"qs12","filter_predicate":"is_empty","filter_term":"T2"}]`,
			want:   []string{"C", "D"},
		},
		{
			name:   "text is not empty",
			filter: `[{"column_key":"qs12","filter_predicate":"is_not_empty","filter_term":"T2"}]`,
			want:   []string{"A", "B"},
		},
		{
			name:   "location is empty",
			filter: `[{"column_key":"hrvC","filter_predicate":"is_empty","filter_term":""}]`,
			want:   []string{"B", "D"},
		},
		{
			name:   "location is not empty",
			filter: `[{"column_key":"hrvC","filter_predicate":"is_not_empty","filter_term":""}]`,
			want:   []string{"A", "C"},
		},
		{
			name:   "number equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"equal","filter_term":14}]`,
			want:   []string{"B"},
		},
		{
			name:   "number empty equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"equal","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number not equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"not_equal","filter_term":14}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "number empty not equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"not_equal","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number less",
			filter: `[{"column_key":"Ytci","filter_predicate":"less","filter_term":15}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "number empty less",
			filter: `[{"column_key":"Ytci","filter_predicate":"less","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number greater",
			filter: `[{"column_key":"Ytci","filter_predicate":"greater","filter_term":10}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "number empty greater",
			filter: `[{"column_key":"Ytci","filter_predicate":"greater","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number less or equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"less_or_equal","filter_term":13}]`,
			want:   []string{"C"},
		},
		{
			name:   "number empty less or equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"less_or_equal","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number greater or equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"greater_or_equal","filter_term":13}]`,
			want:   []string{"B"},
		},
		{
			name:   "number empty greater or equal",
			filter: `[{"column_key":"Ytci","filter_predicate":"greater_or_equal","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "number is empty",
			filter: `[{"column_key":"Ytci","filter_predicate":"is_empty","filter_term":13}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "number is not empty",
			filter: `[{"column_key":"Ytci","filter_predicate":"is_not_empty","filter_term":13}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "single select is",
			filter: `[{"column_key":"6BZA","filter_predicate":"is","filter_term":"354489"}]`,
			want:   []string{"A"},
		},
		{
			name:   "single select empty is",
			filter: `[{"column_key":"6BZA","filter_predicate":"is","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "single select is not",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_not","filter_term":"354489"}]`,
			want:   []string{"B", "C", "D"},
		},
		{
			name:   "single select empty is not",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_not","filter_term":""}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "single select is any",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_any_of","filter_term":["307636","365914"]}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "single select empty is any",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_any_of","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "single select is not any",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_none_of","filter_term":["307636","365914"]}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "single select empty is not any",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_none_of","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "single select is empty",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_empty","filter_term":""}]`,
			want:   []string{"D"},
		},
		{
			name:   "single select is not empty",
			filter: `[{"column_key":"6BZA","filter_predicate":"is_not_empty","filter_term":""}]`,
			want:   []string{"A", "B", "C"},
		},
		{
			name:   "multi select has any of",
			filter: `[{"column_key":"66l3","filter_predicate":"has_any_of","filter_term":["154017","614799"]}]`,
			want:   []string{"A", "B", "D"},
		},
		{
			name:   "multi select empty has any of",
			filter: `[{"column_key":"66l3","filter_predicate":"has_any_of","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "multi select has all of ",
			filter: `[{"column_key":"66l3","filter_predicate":"has_all_of","filter_term":["154017","614799"]}]`,
			want:   []string{"D"},
		},
		{
			name:   "multi select empty has all of ",
			filter: `[{"column_key":"66l3","filter_predicate":"has_all_of","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "multi select has none of",
			filter: `[{"column_key":"66l3","filter_predicate":"has_none_of","filter_term":["154017","614799"]}]`,
			want:   []string{"C"},
		},
		{
			name:   "multi select empty has none of",
			filter: `[{"column_key":"66l3","filter_predicate":"has_none_of","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "multi select is exactly",
			filter: `[{"column_key":"66l3","filter_predicate":"is_exactly","filter_term":["154017","785807"]}]`,
			want:   []string{"A"},
		},
		{
			name:   "multi select empty is exactly",
			filter: `[{"column_key":"66l3","filter_predicate":"is_exactly","filter_term":[]}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "multi select is empty",
			filter: `[{"column_key":"66l3","filter_predicate":"is_empty","filter_term":[]}]`,
			want:   []string{"C"},
		},
		{
			name:   "multi select is not empty",
			filter: `[{"column_key":"66l3","filter_predicate":"is_not_empty","filter_term":[]}]`,
			want:   []string{"A", "B", "D"},
		},
		{
			name:   "date is",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"2024-01-11","filter_term_modifier":"exact_date"}]`,
			want:   []string{"C"},
		},
		{
			name:   "date is today",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"today"}]`,
			want:   []string{},
		},
		{
			name:   "date is tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{},
		},
		{
			name:   "date is yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{},
		},
		{
			name:   "date is a week ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is number of days ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":1,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":1,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date empty is",
			filter: `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is not",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"2024-01-11","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "date is not today",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"today"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not a week ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not number of days ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":10,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is not number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":10,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date empty is not",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is within this year",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"2024-01-11","filter_term_modifier":"this_year"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is within last year",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_past_year"}]`,
			want:   []string{},
		},
		{
			name:   "date is within next year",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_next_year"}]`,
			want:   []string{},
		},
		{
			name:   "date is within last week",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_past_week"}]`,
			want:   []string{},
		},
		{
			name:   "date is within last month",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_past_month"}]`,
			want:   []string{},
		},

		{
			name:   "date is within this week",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"this_week"}]`,
			want:   []string{},
		},
		{
			name:   "date is within this month",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"this_week"}]`,
			want:   []string{},
		},
		{
			name:   "date is within next week",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_next_week"}]`,
			want:   []string{},
		},
		{
			name:   "date is within next month",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":"","filter_term_modifier":"the_next_month"}]`,
			want:   []string{},
		},
		{
			name:   "date is within next number of days",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":10,"filter_term_modifier":"the_next_numbers_of_days"}]`,
			want:   []string{},
		},
		{
			name:   "date is within last number of days",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_within","filter_term":10,"filter_term_modifier":"the_past_numbers_of_days"}]`,
			want:   []string{},
		},
		{
			name:   "date is before",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "C"},
		},
		{
			name:   "date is before today",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"today"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date empty is before",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is after",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"D"},
		},
		{
			name:   "date is after today",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"today"}]`,
			want:   []string{},
		},
		{
			name:   "date is after tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{},
		},
		{
			name:   "date is after yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{},
		},
		{
			name:   "date is after a week agp",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is after a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is after a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is after a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is after number of days ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":10,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is after number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":10,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date empty is after",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_after","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is on or before",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "C"},
		},
		{
			name:   "date is on or before tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before a week ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":10,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is on or before number of days ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":10,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date empty is on or before",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_before","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is on or after",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"D"},
		},
		{
			name:   "date is on or after tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after a week ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":10,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{},
		},
		{
			name:   "date is on or after number of days ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":10,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{},
		},
		{
			name:   "date empty is on or after",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_on_or_after","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "date is empty",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_empty","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"B"},
		},
		{
			name:   "date is not empty",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_not_empty","filter_term":"2024-01-13","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before tomorrow",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"tomorrow"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before yesterday",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"yesterday"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before a week ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"one_week_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before a week from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"one_week_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before a month ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"one_month_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before a month from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":"","filter_term_modifier":"one_month_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before number day ago",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":10,"filter_term_modifier":"number_of_days_ago"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "date is before number of days from now",
			filter: `[{"column_key":"bLd8","filter_predicate":"is_before","filter_term":10,"filter_term_modifier":"number_of_days_from_now"}]`,
			want:   []string{"A", "C", "D"},
		},
		{
			name:   "check box is false",
			filter: `[{"column_key":"vkAH","filter_predicate":"is","filter_term":false,"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "C"},
		},
		{
			name:   "check box is true",
			filter: `[{"column_key":"vkAH","filter_predicate":"is","filter_term":true,"filter_term_modifier":"exact_date"}]`,
			want:   []string{"B", "D"},
		},
		{
			name:   "check box empty is",
			filter: `[{"column_key":"vkAH","filter_predicate":"is","filter_term":"","filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "Collaborator contains",
			filter: `[{"column_key":"7Jc0","filter_predicate":"has_any_of","filter_term":["c6580a35560244bb9678c70bcdb55df5@auth.local"],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "Collaborator contains all",
			filter: `[{"column_key":"7Jc0","filter_predicate":"has_all_of","filter_term":["c6580a35560244bb9678c70bcdb55df5@auth.local"],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "Collaborator empty contains all",
			filter: `[{"column_key":"7Jc0","filter_predicate":"has_all_of","filter_term":[],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "Collaborator not contains",
			filter: `[{"column_key":"7Jc0","filter_predicate":"has_none_of","filter_term":["c6580a35560244bb9678c70bcdb55df5@auth.local"],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "Collaborator empty not contains",
			filter: `[{"column_key":"7Jc0","filter_predicate":"has_none_of","filter_term":[],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "Collaborator is",
			filter: `[{"column_key":"7Jc0","filter_predicate":"is_exactly","filter_term":["c6580a35560244bb9678c70bcdb55df5@auth.local"],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "D"},
		},
		{
			name:   "Collaborator empty is",
			filter: `[{"column_key":"7Jc0","filter_predicate":"is_exactly","filter_term":[],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "B", "C", "D"},
		},
		{
			name:   "Collaborator is empty",
			filter: `[{"column_key":"7Jc0","filter_predicate":"is_empty","filter_term":[],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"B", "C"},
		},
		{
			name:   "Collaborator is not empty",
			filter: `[{"column_key":"7Jc0","filter_predicate":"is_not_empty","filter_term":[],"filter_term_modifier":"exact_date"}]`,
			want:   []string{"A", "D"},
		},
		{
			name:        "Collaborator include Me",
			filter:      `[{"column_key":"7Jc0","filter_predicate":"include_me"}]`,
			want:        []string{"A", "D"},
			skipFormula: true,
		},
		{
			name:     "Formula name",
			filter:   `[{"column_key":"qv11","filter_predicate":"is","filter_term":"C"}]`,
			want:     []string{"C"},
			skipDuck: true,
		},
		{
			name:     "Formula number",
			filter:   `[{"column_key":"AaEh","filter_predicate":"equal","filter_term":12}]`,
			want:     []string{"C"},
			skipDuck: true,
		},
		{
			name:     "Formula date",
			filter:   `[{"column_key":"bLd8","filter_predicate":"is","filter_term":"2024-01-01","filter_term_modifier":"exact_date"}]`,
			want:     []string{"A"},
			skipDuck: true,
		},
		{
			name:     "Formula select",
			filter:   `[{"column_key":"9JDU","filter_predicate":"is","filter_term":"B"}]`,
			want:     []string{"B"},
			skipDuck: true,
		},
		{
			name:     "Formula checkbox",
			filter:   `[{"column_key":"5BGn","filter_predicate":"is","filter_term":false}]`,
			want:     []string{"A", "C"},
			skipDuck: true,
		},
		{
			name: "Sub Filter",
			filter: `
[
  {
    "filter_conjunction": "AND",
    "filters": [
      {
        "column_key": "0000",
        "filter_predicate": "is",
        "filter_term": "A"
      }
    ]
  },
  {
    "filter_conjunction": "AND",
    "filters": [
      {
        "column_key": "qs12",
        "filter_predicate": "contains",
        "filter_term": "T"
      }
    ]
  }
]`,
			want:        []string{"A"},
			skipDuck:    true,
			skipFormula: true,
		},
		{
			name:     "department-is",
			skipDuck: true,
			filter:   `[{"column_key": "Ial0", "filter_predicate": "is","filter_term": 1}]`,
			want:     []string{"A"},
		},
		{
			name:     "department is not",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_not","filter_term":1}]`,
			want:     []string{"B", "C", "D"},
		},
		{
			name:     "department is current user department",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is","filter_term":"current_user_department"}]`,
			want:     []string{"A"},
		},
		{
			name:     "department is not current user department",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_not","filter_term":"current_user_department"}]`,
			want:     []string{"B", "C", "D"},
		},
		{
			name:     "department is current user department and sub",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is","filter_term":"current_user_department_and_sub"}]`,
			want:     []string{"A", "C"},
		},
		{
			name:     "department is not current user department and sub",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_not","filter_term":"current_user_department_and_sub"}]`,
			want:     []string{"B", "D"},
		},
		{
			name:     "department has any of input and current user department",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_any_of","filter_term":["current_user_department",2]}]`,
			want:     []string{"A", "C"},
		},
		{
			name:     "department has none of input and current user department",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_none_of","filter_term":[1,2,"current_user_department"]}]`,
			want:     []string{"B", "D"},
		},
		{
			name:     "department is empty",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_empty","filter_term":""}]`,
			want:     []string{"B", "D"},
		},
		{
			name:     "department is not empty",
			skipDuck: true,
			filter:   `[{"column_key":"Ial0","filter_predicate":"is_not_empty","filter_term":""}]`,
			want:     []string{"A", "C"},
		},
	}

	table, err := base.GetTableByName("Table1", false, nil)
	if err != nil {
		t.Errorf("failed to get Table1: %v", err)
		t.FailNow()
	}

	for _, v := range testCases {
		err := checkWithDbSql(base, table.Id, v.want, v.filter)
		if err != nil {
			t.Errorf("[%s] error: %s", v.name, err)
			t.FailNow()
		}
		if !v.skipFormula {
			err = checkWithFormula(base, table.Id, v.want, v.filter)
			if err != nil {
				t.Errorf("[%s] error: %s", v.name, err)
				t.FailNow()
			}
		}
	}
}

func checkWithDbSql(base *bm.Base, tableId string, want []string, filter string) error {
	var conditions []interface{}
	_ = json.Unmarshal([]byte(filter), &conditions)
	sql, err := formula.FilterToDbSql(base, tableId, nil, nil, false, 0, 1000, conditions, "AND", _testuser)
	if err != nil {
		return err
	}
	node, err := parser.Parse(sql)
	if err != nil {
		err := fmt.Errorf("failed to parse sql statemnt %s: %v", sql, err)
		return err
	}

	wg := sync.WaitGroup{}

	bases := optimizer.NewBases()
	bases.KV[base.ID] = base
	s, ok := node.(*ast.SelectStmt)
	if !ok {
		return fmt.Errorf("invalid sql: %s", sql)
	}
	_, exec, err := optimizer.OptimizeSelectStmt(context.Background(), &wg, s, nil, bases, optimizer.Flags{}, nil)
	if err != nil {
		return err
	}
	op, err := execute.Execute(exec)
	if err != nil {
		err := fmt.Errorf("failed to execute plan: %s: %v", sql, err)
		return err
	}
	var rows []map[string]interface{}
	switch node.(type) {
	// Only SELECT and EXPLAIN statements return rows.
	case *ast.SelectStmt:
		data, err := execute.Output(op)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &rows); err != nil {
			return err
		}
	default:
		return fmt.Errorf("invalid sql: %s", sql)
	}
	wg.Wait()
	if err := execute.Error(context.Background(), exec); err != nil {
		return err
	}
	var result = make([]string, 0)
	for _, row := range rows {
		str, _ := row["0000"].(string)
		result = append(result, str)
	}
	if !reflect.DeepEqual(result, want) {
		return fmt.Errorf("want:\n %s \n,but got:\n %s \nSQL:%s", want, result, sql)
	}

	return nil
}

func checkWithFormula(base *bm.Base, tableId string, want []string, filter string) error {
	var conditions []interface{}
	_ = json.Unmarshal([]byte(filter), &conditions)

	formulaStr, err := formula.GenFormulaCondition(base, tableId, "AND", conditions, _testuser)
	if err != nil {
		return err
	}
	if formulaStr == "" {
		return nil
	}
	f, err := parser2.Parse(formulaStr)
	if err != nil {
		return err
	}
	refs := make(map[string]*parser2.ColumnNameExpr)
	err = f.Check(tableId, base, refs)
	if err != nil {
		return fmt.Errorf("failed to check formula: %s: %v", formulaStr, err)
	}
	refColumns := resoleRefColumns(conditions)
	cal, err := formula.NewCalculator(base, "Table1", refColumns, refColumns, nil)
	if err != nil {
		return err
	}
	defer cal.Close()

	table, err := base.GetTableByID(tableId, false, nil)
	if err != nil {
		return err
	}

	tx, err := base.NewReadTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	it := table.NewIterator(false, tx)
	defer it.Close()

	var result = make([]string, 0)
	for it.Seek(0); it.Valid(); it.Next() {
		item, err := it.Item()
		if err != nil {
			return err
		}
		row := sqltypes.SQLRow(item.Value)

		cal.Calc(row, nil, formula.FilterMode)
		kind, value, err := f.Eval(row, nil)
		if err != nil {
			if errors.Is(err, parser2.ErrValue) {
				continue
			}
			return fmt.Errorf("formula: %s execut error: %w", formulaStr, err)
		}
		if !satisfy(kind, value) {
			continue
		}
		str, _ := row.Get("0000").(string)
		result = append(result, str)
	}

	if !reflect.DeepEqual(result, want) {
		return fmt.Errorf("want:\n %s \n but got:\n %s \n formula: %s", want, result, formulaStr)
	}

	return nil
}

func satisfy(kind sqltypes.Kind, val interface{}) bool {
	switch kind {
	case sqltypes.KindFloat, sqltypes.KindDuration:
		if val, _ := val.(float64); val == 0 {
			return false
		}
	case sqltypes.KindBool:
		if val, _ := val.(bool); !val {
			return false
		}
	default:
		return false
	}
	return true
}

func resoleRefColumns(conditions []interface{}) []string {
	cod := conditions[0]
	colKey := []string{cod.(map[string]interface{})["column_key"].(string)}
	return colKey
}
