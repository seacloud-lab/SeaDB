package execute

import (
	"bytes"
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	jsoniter "github.com/json-iterator/go"
	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

// SelectOp is the root operator of a SELECT query plan. It projects rows to
// JSON objects (the SELECT List) mannually for performance reason..
type SelectOp struct {
	Plan   *plan.SelectOp
	ctx    context.Context
	cancel context.CancelFunc
	wg     *sync.WaitGroup

	input <-chan sqltypes.SQLRow
	err   error
}

func NewSelectOp(plan *plan.SelectOp, ctx context.Context, cancel context.CancelFunc, wg *sync.WaitGroup) *SelectOp {
	op := new(SelectOp)
	op.Plan = plan
	op.ctx = ctx
	op.cancel = cancel
	op.wg = wg
	return op
}

func (op *SelectOp) SetInput(i int, ch <-chan sqltypes.SQLRow) {
	op.input = ch
}

func (op *SelectOp) Output() chan sqltypes.SQLRow {
	return nil
}

func (op *SelectOp) Start() {
	op.wg.Add(1)
}

func (op *SelectOp) Error() error {
	return op.err
}

func (op *SelectOp) close() {
	if err := recover(); err != nil {
		op.err = fmt.Errorf("select operator crashed: %v\n%s", err, debug.Stack())
	}
	op.cancel()
	op.wg.Done()
}

func (op *SelectOp) WriteJSON(buf *bytes.Buffer) {
	defer op.close()

	buf.WriteString("[")
	for i := 0; ; i++ {
		row, ok := <-op.input
		if !ok {
			break
		}

		if i > 0 {
			buf.WriteString(",{")
		} else {
			buf.WriteString("{")
		}

		for j, projection := range op.Plan.Projections {
			if j > 0 {
				buf.WriteString(",")
			}

			buf.WriteString(projection.Key)
			buf.WriteString(":")
			buf.Write(op.cast(row, projection))
		}

		buf.WriteString("}")
	}
	buf.WriteString("]")
}

func (op *SelectOp) cast(row sqltypes.SQLRow, p *plan.Projection) []byte {
	var value interface{}
	if jointRow, ok := row.(*sqltypes.JointRow); ok && p.TableID != "" {
		value = jointRow.Gets(p.JoinIndex, p.ColumnKey)
	} else if duckDBRow, ok := row.(sqltypes.DuckDBRow); ok {
		key := p.ColumnKey
		if p.TableID != "" {
			key = p.TableID + "_" + p.ColumnKey
		}
		value = duckDBRow.Get(key)
	} else {
		value = row.Get(p.ColumnKey)
	}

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

	data, err := jsoniter.Marshal(value)
	if err != nil {
		data = []byte("null")
	}

	return data
}
