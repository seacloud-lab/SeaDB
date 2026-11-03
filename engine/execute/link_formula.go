package execute

import (
	"slices"
	"strings"

	formula "github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const autoLinkDisplayLimit = 100

type linkCalculator struct {
	plan *plan.AutoLinkPlan
	rows []sqltypes.SQLRow
}

func newLinkCalculator(p *plan.AutoLinkPlan) *linkCalculator {
	return &linkCalculator{plan: p}
}

func normalizeLinkValue(value any, kind sqltypes.Kind) any {
	if value == nil {
		if kind == sqltypes.KindBool {
			return false
		}
		return nil
	}

	if list, ok := value.(*sqltypes.SQLSlice); ok && list == nil {
		return nil
	}
	return value
}

func (calc *linkCalculator) update(row sqltypes.SQLRow) {
	if sqltypes.IsNull(row.Gets(1, "_pk")) {
		return
	}
	calc.rows = append(calc.rows, row)
}

func (calc *linkCalculator) finish(result *AutoLinkResult) error {
	hasLookup := false
	// Calculate the rollup formula first. Sorting by _pk is not required at this stage.
	for _, f := range calc.plan.LinkFormulas {
		if f.Formula == "lookup" {
			hasLookup = true
		}
		if f.Formula != "rollup" {
			continue
		}

		value, err := calc.rollup(f)
		if err != nil {
			return err
		}
		result.FormulaValues[f.ColumnKey] = append(result.FormulaValues[f.ColumnKey], value)
	}

	if !calc.plan.ComputeAutoLink && !hasLookup {
		return nil
	}

	slices.SortStableFunc(calc.rows, func(x, y sqltypes.SQLRow) int {
		return sqltypes.CompareAscNF(x.Gets(1, "_pk"), y.Gets(1, "_pk"))
	})
	displayRows := calc.rows[:min(len(calc.rows), autoLinkDisplayLimit)]

	if calc.plan.ComputeAutoLink {
		autoLinkValue := sqltypes.NewSQLSlice(calc.plan.DisplayColumnKind)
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
			appendLookup(value, row.Gets(1, f.TargetColumnKey))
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

func (calc *linkCalculator) rollup(f sqltypes.LinkFormulaInfo) (any, error) {
	if len(calc.rows) == 0 {
		return nil, nil
	}

	var sum float64
	var count int64
	var extreme any
	var text strings.Builder
	for _, row := range calc.rows {
		value := normalizeLinkValue(row.Gets(1, f.TargetColumnKey), f.TargetColumn.Kind)
		switch f.SummaryMethod {
		case "sum", "average":
			n, _ := sqltypes.ToFloat64(value)
			sum += n
		case "count":
			if value != nil {
				count++
			}
		case "min", "max":
			if value != nil && (extreme == nil ||
				f.SummaryMethod == "min" && sqltypes.CompareAscNF(value, extreme) < 0 ||
				f.SummaryMethod == "max" && sqltypes.CompareAscNF(value, extreme) > 0) {
				extreme = value
			}
		case "concatenate":
			partStr, err := concatenateLinkValue(f.TargetColumn, value)
			if err != nil {
				return nil, err
			}
			if partStr != "" {
				if text.Len() > 0 {
					text.WriteByte(' ')
				}
				text.WriteString(partStr)
			}
		}
	}

	switch f.SummaryMethod {
	case "sum":
		return sum, nil
	case "average":
		return sum / float64(len(calc.rows)), nil
	case "count":
		return count, nil
	case "min", "max":
		return extreme, nil
	case "concatenate":
		return text.String(), nil
	}
	return nil, nil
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

		_, displayValue := list.FirstDisplayValue()
		return concatenateLinkValue(&copyColumn, displayValue)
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
