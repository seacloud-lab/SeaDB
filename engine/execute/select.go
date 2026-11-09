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

	columnKeys       []string
	projectionGroups map[int]*projectionGroup

	input utils.Iter[sqltypes.SQLRow]
}

type projectionGroup struct {
	keys      []string
	positions []int
}

func NewSelectOp(plan *plan.SelectOp, ctx context.Context) *SelectOp {
	op := new(SelectOp)
	op.Plan = plan
	op.ctx = ctx

	op.columnKeys = make([]string, len(op.Plan.Projections))
	op.projectionGroups = make(map[int]*projectionGroup)

	for i, p := range op.Plan.Projections {
		op.columnKeys[i] = p.ColumnKey

		joinIndex := p.JoinIndex
		if p.TableID == "" {
			joinIndex = -1
		}

		group := op.projectionGroups[joinIndex]
		if group == nil {
			group = &projectionGroup{}
			op.projectionGroups[joinIndex] = group
		}
		group.keys = append(group.keys, p.ColumnKey)
		group.positions = append(group.positions, i)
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
		for joinIndex, group := range op.projectionGroups {
			var (
				joinValues []any
				err        error
			)
			if joinIndex >= 0 {
				joinValues, err = x.GetsColumns(joinIndex, group.keys)
			} else {
				joinValues, err = x.GetColumns(group.keys)
			}
			if err != nil {
				log.Errorf("failed to get joint row values: %v", err)
			}
			for i, value := range joinValues {
				values[group.positions[i]] = value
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
	if p.TimeFormat != "" {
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

	if p.IDToNames != nil {
		switch x := value.(type) {
		case *sqltypes.SQLSlice:
			names := make([]any, 0, len(x.Elements))
			for _, element := range x.Elements {
				switch y := element.(type) {
				case *sqltypes.LinkedRow:
					row := *y
					if id, ok := row.DisplayValue.(string); ok {
						row.DisplayValue = p.IDToNames[id]
					}
					names = append(names, &row)
				case string:
					names = append(names, p.IDToNames[y])
				default:
					names = append(names, y)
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
