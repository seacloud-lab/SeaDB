package execute

import (
	"slices"
	"strings"

	formula "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const autoLinkDisplayLimit = 100

// linkCalculator computes one source row's auto-link and link-formula values.
// Rollups consume every matching target row; only auto-link and lookup retain
// the first autoLinkDisplayLimit input rows, which finish sorts by target _pk.
type linkCalculator struct {
	plan        *plan.AutoLinkPlan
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
	calc := &linkCalculator{plan: p, rollups: make(map[string]*linkRollup)}
	if p.ComputeAutoLink {
		calc.rows = make([]sqltypes.SQLRow, 0)
	}

	for _, f := range p.LinkFormulas {
		if f.Formula == "countlinks" {
			continue
		} else if f.Formula == "lookup" {
			calc.rows = make([]sqltypes.SQLRow, 0)
			continue
		}

		rollup := calc.rollups[f.TargetColumnKey]
		if rollup == nil {
			rollup = &linkRollup{column: f.TargetColumn}
			calc.rollups[f.TargetColumnKey] = rollup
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

	calc.matchedRows++
	for key, rollup := range calc.rollups {
		value := normalizeLinkValue(row.Gets(1, key), rollup.column.Kind)
		if err := rollup.update(value); err != nil {
			return err
		}
	}
	if calc.rows != nil && len(calc.rows) < autoLinkDisplayLimit {
		calc.rows = append(calc.rows, row)
	}
	return nil
}

func (calc *linkCalculator) finish(result *AutoLinkResult) error {
	for _, f := range calc.plan.LinkFormulas {
		if f.Formula == "countlinks" {
			result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], calc.matchedRows)
			continue
		} else if f.Formula != "rollup" {
			continue
		}

		var value any
		if calc.matchedRows > 0 {
			rollup := calc.rollups[f.TargetColumnKey]
			switch f.SummaryMethod {
			case "sum":
				value = rollup.sum
			case "average":
				value = rollup.sum / float64(calc.matchedRows)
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

	if calc.rows == nil {
		return nil
	}

	slices.SortStableFunc(calc.rows, func(x, y sqltypes.SQLRow) int {
		return sqltypes.CompareAscNF(x.Gets(1, "_pk"), y.Gets(1, "_pk"))
	})
	displayRows := calc.rows

	if calc.plan.ComputeAutoLink {
		autoLinkValue := sqltypes.NewSQLSlice(sqltypes.KindLinkedRow)
		autoLinkValue.DisplayValKind = calc.plan.DisplayColumnKind
		for _, row := range displayRows {
			pk, _ := sqltypes.ToInt64(row.Gets(1, "_pk"))
			value := row.Gets(1, calc.plan.DisplayColumnKey)
			autoLinkValue.Elements = append(autoLinkValue.Elements, &sqltypes.LinkedRow{PrimaryKey: pk, DisplayValue: value})
		}
		result.AutoLinkValues = append(result.AutoLinkValues, autoLinkValue)
	}

	for _, f := range calc.plan.LinkFormulas {
		if f.Formula != "lookup" {
			continue
		}

		value := sqltypes.NewSQLSlice(f.ElmtKind)
		for _, row := range displayRows {
			displayValue := row.Gets(1, f.TargetColumnKey)
			// An empty list displayValue contributes no elements, unlike a scalar bool NULL.
			if displayValue == nil && f.TargetColumn.Kind == sqltypes.KindSlice {
				continue
			}
			appendLookup(value, displayValue)
		}
		result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], value)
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
