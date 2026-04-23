package execute

import (
	"context"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

// InMemLimitOp represents order by operator.
type InMemLimitOp struct {
	basicOperator
	plan *plan.LimitOp
}

func NewLimitOp(plan *plan.LimitOp, ctx context.Context) *InMemLimitOp {
	op := new(InMemLimitOp)
	op.initBasicOperator(ctx)
	op.plan = plan
	return op
}

func (op *InMemLimitOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		offset := op.plan.Offset
		limit := op.plan.Count

		it := op.input
		for row := range it.Range() {
			if offset > 0 {
				offset--
				continue
			}

			// if skip is true, we just output all rows.
			if !op.plan.Skip {
				if limit <= 0 {
					break
				}
				limit--
			}

			if !yield(row) {
				return nil
			}
		}
		return it.Error()
	})
}
