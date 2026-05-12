package execute

import (
	"bytes"
	"context"
	"time"

	"github.com/bytedance/sonic"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
	log "github.com/sirupsen/logrus"
)

// SelectOp is the root operator of a SELECT query plan. It projects rows to
// JSON objects (the SELECT List) mannually for performance reason..
type SelectOp struct {
	Plan *plan.SelectOp
	ctx  context.Context

	columnKeys            []string
	columnKeysByJoinIndex map[int][]string
	positionsByJoinIndex  map[int][]int

	input utils.Iter[sqltypes.SQLRow]
}

func NewSelectOp(plan *plan.SelectOp, ctx context.Context) *SelectOp {
	op := new(SelectOp)
	op.Plan = plan
	op.ctx = ctx

	op.columnKeys = make([]string, len(op.Plan.Projections))
	op.columnKeysByJoinIndex = make(map[int][]string)
	op.positionsByJoinIndex = make(map[int][]int)

	for i, p := range op.Plan.Projections {
		op.columnKeys[i] = p.ColumnKey

		joinIndex := p.JoinIndex
		if p.TableID == "" {
			joinIndex = -1
		}

		keys := op.columnKeysByJoinIndex[joinIndex]
		keys = append(keys, p.ColumnKey)
		positions := op.positionsByJoinIndex[joinIndex]
		positions = append(positions, i)

		op.columnKeysByJoinIndex[joinIndex] = keys
		op.positionsByJoinIndex[joinIndex] = positions
	}

	return op
}

func (op *SelectOp) SetInput(i int, it utils.Iter[sqltypes.SQLRow]) {
	op.input = it
}

func (op *SelectOp) Output() utils.Iter[sqltypes.SQLRow] {
	return nil
}

func (op *SelectOp) WriteJSON(buf *bytes.Buffer) error {
	buf.WriteString("[")
	var i int

	it := op.input
	for row := range it.Range() {
		if i > 0 {
			buf.WriteString(",{")
		} else {
			buf.WriteString("{")
		}

		values := op.getValues(row)
		for j, projection := range op.Plan.Projections {
			if j > 0 {
				buf.WriteString(",")
			}

			buf.WriteString(projection.Key)
			buf.WriteString(":")
			buf.Write(op.cast(values[j], projection))
		}

		buf.WriteString("}")
		i++
	}
	if it.Error() != nil {
		return it.Error()
	}

	buf.WriteString("]")

	return nil
}

func (op *SelectOp) getValues(row sqltypes.SQLRow) []any {
	switch x := row.(type) {
	case *sqltypes.JointRow:
		values := make([]any, len(op.Plan.Projections))
		for joinIndex, keys := range op.columnKeysByJoinIndex {
			if joinIndex >= 0 {
				joinValues, err := x.GetsColumns(joinIndex, keys)
				if err != nil {
					log.Errorf("failed to get joint row values: %v", err)
				}
				positions := op.positionsByJoinIndex[joinIndex]
				for i, value := range joinValues {
					values[positions[i]] = value
				}
			} else {
				joinValues, err := x.GetColumns(keys)
				if err != nil {
					log.Errorf("failed to get joint row values: %v", err)
				}
				positions := op.positionsByJoinIndex[joinIndex]
				for i, value := range joinValues {
					values[positions[i]] = value
				}
			}
		}
		return values
	default:
		values, err := row.GetColumns(op.columnKeys)
		if err != nil {
			log.Errorf("failed to get row values: %v", err)
		}
		return values
	}
}

func (op *SelectOp) cast(value any, p *plan.Projection) []byte {
	if p.ProcessLink {
		if x, ok := value.(*sqltypes.SQLSlice); ok {
			if x.Elements == nil {
				value = []interface{}{}
			} else {
				rowIds := make([]interface{}, 0)
				for _, link := range x.Elements {
					if lnkRow, ok := link.(*sqltypes.LinkedRow); ok {
						rowIds = append(rowIds, lnkRow.RowID)
					}
				}
				value = rowIds
			}
		}
	}

	// the time format is always contains a default value,
	// but it doesn't apply to UTC time.
	if p.TimeFormat != "" && !p.ConvertUTC {
		switch t := value.(type) {
		case time.Time:
			value = t.Format(p.TimeFormat)
		// the column may be a formula returns a date.
		case sqltypes.Time:
			t.FormatStr = p.TimeFormat
			value = t.ConvertString()
		case *sqltypes.SQLSlice:
			if t.Elements == nil {
				value = []interface{}{}
			} else {
				if t.ElmtKind == sqltypes.KindTime {
					times := make([]interface{}, 0)
					for _, elem := range t.Elements {
						switch x := elem.(type) {
						case time.Time:
							times = append(times, x.Format(p.TimeFormat))
						case sqltypes.Time:
							x.FormatStr = p.TimeFormat
							times = append(times, x.ConvertString())
						}
					}
					value = times
				}
			}
		}
	}

	if p.ConvertUTC {
		if t, ok := value.(time.Time); ok {
			// make sure utc time end with +00:00 instead of Z.
			value = t.UTC().Format("2006-01-02T15:04:05.000+00:00")
		}
	}

	if p.IDToNames != nil {
		switch x := value.(type) {
		case *sqltypes.SQLSlice:
			names := []string{}
			for _, element := range x.Elements {
				switch x := element.(type) {
				case string:
					name, ok := p.IDToNames[x]
					if ok {
						names = append(names, name)
					}
				case *sqltypes.LinkedRow:
					val, _ := x.DisplayValue.(string)
					name, ok := p.IDToNames[val]
					if ok {
						names = append(names, name)
					}
				}
			}
			value = names
		case string:
			value = p.IDToNames[x]
		}
	}

	// We don't truncate the SQLSlice value of multiple-select columns.
	if p.IsMultiSelect {
		switch x := value.(type) {
		case *sqltypes.SQLSlice:
			if x.Elements == nil {
				value = []interface{}{}
			} else {
				value = x.Elements
			}
		}
	}

	data, err := sonic.Marshal(value)
	if err != nil {
		data = []byte("null")
	}

	return data
}
