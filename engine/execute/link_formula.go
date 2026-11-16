package execute

import (
	"slices"
	"strings"

	formula "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const autoLinkDisplayLimit = 100

// linkCalculator computes one source row's outputs from a shared auto-link JOIN.
// Each filtered formula has independent state; unfiltered formulas share a group.
type linkCalculator struct {
	plan   *plan.AutoLinkPlan
	rows   []sqltypes.SQLRow
	groups []*linkFormulaGroup
}

type linkFormulaGroup struct {
	filter      ast.ExprNode
	formulas    []plan.LinkFormula
	rows        []sqltypes.SQLRow
	rollups     map[string]*linkRollup
	matchedRows int64
}

// linkRollup holds incremental aggregation state for one target column.
// Formulas on that column share a field read and each distinct aggregation;
// concatenate appends values in input order without retaining joined rows.
type linkRollup struct {
	column  *sqltypes.Column
	methods []string
	sum     float64
	count   int64
	min     any
	max     any
	text    strings.Builder
}

func newLinkCalculator(p *plan.AutoLinkPlan) *linkCalculator {
	calc := &linkCalculator{plan: p}
	var unfiltered *linkFormulaGroup
	if p.ComputeAutoLink {
		calc.rows = make([]sqltypes.SQLRow, 0)
	}

	for _, f := range p.LinkFormulas {
		group := unfiltered
		if f.Filter != nil || group == nil {
			group = &linkFormulaGroup{filter: f.Filter, rollups: make(map[string]*linkRollup)}
			calc.groups = append(calc.groups, group)
			if f.Filter == nil {
				unfiltered = group
			}
		}
		group.formulas = append(group.formulas, f)
		if f.Formula == "lookup" {
			group.rows = make([]sqltypes.SQLRow, 0)
			continue
		}
		if f.Formula == "countlinks" {
			continue
		}

		rollup := group.rollups[f.TargetColumnKey]
		if rollup == nil {
			rollup = &linkRollup{column: f.TargetColumn}
			group.rollups[f.TargetColumnKey] = rollup
		}

		method := f.SummaryMethod
		if method == "average" {
			// Average reuses sum's accumulator and divides by matchedRows in finish.
			// Registering only sum avoids adding each value twice when both are used.
			method = "sum"
		}
		if !slices.Contains(rollup.methods, method) {
			rollup.methods = append(rollup.methods, method)
		}
	}

	return calc
}

func normalizeLinkValue(value any, kind sqltypes.Kind) any {
	if value == nil {
		if kind == sqltypes.KindBool {
			return false
		}
		return nil
	}

	return value
}

func (calc *linkCalculator) update(row sqltypes.SQLRow) error {
	if sqltypes.IsNull(row.Gets(1, "_pk")) {
		return nil
	}

	for _, group := range calc.groups {
		matches, err := (&basicOperator{}).satisfyWithError(group.filter, row)
		if err != nil {
			return err
		}
		if !matches {
			continue
		}
		group.matchedRows++
		for key, rollup := range group.rollups {
			value := normalizeLinkValue(row.Gets(1, key), rollup.column.Kind)
			if err := rollup.update(value); err != nil {
				return err
			}
		}
		if group.rows != nil && len(group.rows) < autoLinkDisplayLimit {
			group.rows = append(group.rows, row)
		}
	}
	if calc.rows != nil && len(calc.rows) < autoLinkDisplayLimit {
		calc.rows = append(calc.rows, row)
	}
	return nil
}

func (group *linkFormulaGroup) finish(result *AutoLinkResult) {
	for _, f := range group.formulas {
		if f.Formula == "countlinks" {
			result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], group.matchedRows)
			continue
		}
		if f.Formula != "rollup" {
			continue
		}

		var value any
		if group.matchedRows > 0 {
			rollup := group.rollups[f.TargetColumnKey]
			switch f.SummaryMethod {
			case "sum":
				value = rollup.sum
			case "average":
				value = rollup.sum / float64(group.matchedRows)
			case "count":
				value = rollup.count
			case "min":
				value = rollup.min
			case "max":
				value = rollup.max
			case "concatenate":
				value = rollup.text.String()
			}
		}
		result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], value)
	}

	slices.SortStableFunc(group.rows, func(x, y sqltypes.SQLRow) int {
		return sqltypes.CompareAscNF(x.Gets(1, "_pk"), y.Gets(1, "_pk"))
	})
	for _, f := range group.formulas {
		if f.Formula != "lookup" {
			continue
		}

		value := sqltypes.NewSQLSlice(f.ElmtKind)
		for _, row := range group.rows {
			displayValue := row.Gets(1, f.TargetColumnKey)
			// An empty list displayValue contributes no elements, unlike a scalar bool NULL.
			if displayValue == nil && f.TargetColumn.Kind == sqltypes.KindSlice {
				continue
			}
			appendLookup(value, displayValue)
		}
		result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], value)
	}
}

func (calc *linkCalculator) finish(result *AutoLinkResult) error {
	for _, group := range calc.groups {
		group.finish(result)
	}
	if calc.plan.ComputeAutoLink {
		slices.SortStableFunc(calc.rows, func(x, y sqltypes.SQLRow) int {
			return sqltypes.CompareAscNF(x.Gets(1, "_pk"), y.Gets(1, "_pk"))
		})
		value := sqltypes.NewSQLSlice(sqltypes.KindLinkedRow)
		value.DisplayValKind = calc.plan.DisplayColumnKind
		for _, row := range calc.rows {
			pk, _ := sqltypes.ToInt64(row.Gets(1, "_pk"))
			value.Elements = append(value.Elements, &sqltypes.LinkedRow{
				PrimaryKey: pk, DisplayValue: row.Gets(1, calc.plan.DisplayColumnKey),
			})
		}
		result.AutoLinkValues = append(result.AutoLinkValues, value)
	}
	return nil
}

func appendLookup(slice *sqltypes.SQLSlice, value any) {
	if list, ok := value.(*sqltypes.SQLSlice); ok {
		if list != nil {
			for _, element := range list.Elements {
				appendLookup(slice, element)
			}
		}
		return
	}

	value = normalizeLinkValue(value, slice.ElmtKind)
	if value != nil && value != "" {
		slice.Elements = append(slice.Elements, value)
	}
}

func (rollup *linkRollup) update(value any) error {
	for _, method := range rollup.methods {
		switch method {
		case "sum":
			n, _ := sqltypes.ToFloat64(value)
			rollup.sum += n
		case "count":
			if value != nil {
				rollup.count++
			}
		case "min":
			if value != nil && (rollup.min == nil || sqltypes.CompareAscNF(value, rollup.min) < 0) {
				rollup.min = value
			}
		case "max":
			if value != nil && (rollup.max == nil || sqltypes.CompareAscNF(value, rollup.max) > 0) {
				rollup.max = value
			}
		case "concatenate":
			partStr, err := concatenateLinkValue(rollup.column, value)
			if err != nil {
				return err
			}
			if partStr != "" {
				if rollup.text.Len() > 0 {
					rollup.text.WriteByte(' ')
				}
				rollup.text.WriteString(partStr)
			}
		}
	}
	return nil
}

func concatenateLinkValue(column *sqltypes.Column, value any) (string, error) {
	if value == nil {
		return "", nil
	}

	if list, ok := value.(*sqltypes.SQLSlice); ok {
		if list == nil {
			return "", nil
		}

		copyColumn := *column
		copyColumn.Kind = column.ElmtKind
		var text strings.Builder
		text.WriteByte('[')
		for i, element := range list.Elements {
			if i > 0 {
				text.WriteByte(',')
			}
			part, err := concatenateLinkValue(&copyColumn, normalizeLinkValue(element, column.ElmtKind))
			if err != nil {
				return "", err
			}
			text.WriteString(part)
		}
		text.WriteByte(']')
		return text.String(), nil
	}

	if column.Type == "single-select" || column.Type == "multiple-select" {
		id, _ := value.(string)
		return column.OptionsByKey[id], nil
	}

	if column.Kind == sqltypes.KindTime {
		if t, ok := sqltypes.GetSqltypesTime(value); ok {
			t.FormatStr = column.GetTimeFormat()
			value = t
		}
	}

	kind := column.Kind
	isNumber := kind == sqltypes.KindFloat64 || kind == sqltypes.KindFloat32 || kind == sqltypes.KindInt
	data, _ := column.Data.(map[string]any)
	return formula.FormatForConcatenate(kind, value, isNumber, data)
}
