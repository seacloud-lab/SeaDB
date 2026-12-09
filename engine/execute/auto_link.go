package execute

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"
)

const autoLinkBatchSize = plan.AutoLinkBatchSize

// AutoLinkOperator holds physical operators constructed during query planning.
// Execution only binds batch inputs and refreshes per-batch operator state.
type AutoLinkOperator struct {
	Plan   *plan.AutoLinkPlan
	joinOp Operator
	// hashJoinScanOp reads the target rows used to build a hash table; nil for Loop Join.
	hashJoinScanOp Operator
	// hashJoinBuildRows caches target rows across batches and links to the same table.
	hashJoinBuildRows *autoLinkHashJoinBuildRows
	tx                kv.Txn
}

func NewAutoLinkOperator(autoLinkPlan *plan.AutoLinkPlan, joinOp, hashJoinScanOp Operator, tx kv.Txn) *AutoLinkOperator {
	return &AutoLinkOperator{
		Plan:           autoLinkPlan,
		joinOp:         joinOp,
		hashJoinScanOp: hashJoinScanOp,
		tx:             tx,
	}
}

func (op *AutoLinkOperator) bindNewContext(ctx context.Context) {
	switch joinOp := op.joinOp.(type) {
	case *LoopJoinOp:
		joinOp.ctx, joinOp.tx, joinOp.shouldDiscardTx = ctx, op.tx, false
	case *HashJoinOp:
		joinOp.ctx, joinOp.tx = ctx, op.tx
	}
	if hashJoinScanOp, ok := op.hashJoinScanOp.(*TableScanOp); ok {
		hashJoinScanOp.ctx, hashJoinScanOp.tx = ctx, op.tx
	}
}

type autoLinkBatchProcessor struct {
	operators []*AutoLinkOperator
}

func newAutoLinkBatchProcessor(operators []*AutoLinkOperator) *autoLinkBatchProcessor {
	processor := &autoLinkBatchProcessor{
		operators: operators,
	}
	buildRowsByTable := make(map[string]*autoLinkHashJoinBuildRows)

	for _, op := range operators {
		if op.hashJoinScanOp == nil {
			continue
		}

		buildRows := op.hashJoinBuildRows
		key := strings.Join([]string{op.Plan.OtherBaseID, op.Plan.OtherTableID}, ".")
		if buildRows == nil {
			buildRows = buildRowsByTable[key]
			if buildRows == nil {
				buildRows = &autoLinkHashJoinBuildRows{}
			}
		}

		buildRowsByTable[key] = buildRows
		op.hashJoinBuildRows = buildRows
	}

	return processor
}

// autoLinkHashJoinBuildRows loads and retains shared rows once.
// Serial joins populate reused column caches lazily when reading these rows.
type autoLinkHashJoinBuildRows struct {
	once sync.Once
	rows []sqltypes.SQLRow
	err  error
}

func autoLinkOutput(ctx context.Context, autoLinkOperators []*AutoLinkOperator,
	input utils.Iter[sqltypes.SQLRow], fields []*ast.SelectField,
	cal *formula.Calculator, satisfy func(sqltypes.SQLRow) bool) utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		processor := newAutoLinkBatchProcessor(autoLinkOperators)

		batchRows := make([]sqltypes.SQLRow, 0, autoLinkBatchSize)

		flush := func() (bool, error) {
			if len(batchRows) == 0 {
				return false, nil
			}

			if err := processor.fillAutoLinks(ctx, batchRows); err != nil {
				return false, err
			}

			for _, row := range batchRows {
				if cal != nil {
					cal.Calc(row, nil, formula.FilterMode)
				}
				if !satisfy(row) {
					continue
				}
				if cal != nil {
					cal.Calc(row, nil, formula.CalculateMode)
				}

				evalExprs(row, fields)
				if !yield(row) {
					return true, nil
				}
			}

			batchRows = batchRows[:0]
			return false, nil
		}

		for row := range input.Range() {
			batchRows = append(batchRows, row)
			if len(batchRows) >= autoLinkBatchSize {
				if stop, err := flush(); err != nil || stop {
					return err
				}
			}
		}

		if input.Error() != nil {
			return input.Error()
		}

		_, err := flush()
		return err
	})
}

// AutoLinkResult contains the computed columns for a batch of source rows.
// Each column's result slice follows the input batch's row order for refill.
type AutoLinkResult struct {
	// AutoLinkValues has one linked-record list per source row; populated only
	// when ComputeAutoLink is true.
	AutoLinkValues []*sqltypes.SQLSlice
	// FormulaValues maps formula column keys to their results for all source
	// rows in the batch. []any represents multiple rows, not a cell's list:
	// each element is a *SQLSlice for lookup, or a scalar/nil for rollup.
	FormulaValues map[string][]any
}

func (processor *autoLinkBatchProcessor) fillAutoLinks(ctx context.Context, rows []sqltypes.SQLRow) error {
	autoLinkOperators := processor.operators
	if len(rows) == 0 || len(autoLinkOperators) == 0 {
		return nil
	}

	values := make([]*AutoLinkResult, len(autoLinkOperators))
	for i, operator := range autoLinkOperators {
		result, err := executeAutoLink(ctx, operator, rows)
		if err != nil {
			return err
		}
		values[i] = result
	}

	for i, autoLinkOperator := range autoLinkOperators {
		for j, row := range rows {
			if autoLinkOperator.Plan.ComputeAutoLink {
				row.Set(autoLinkOperator.Plan.ColumnKey, values[i].AutoLinkValues[j])
			}
			for key, formulaValues := range values[i].FormulaValues {
				row.Set(key, formulaValues[j])
			}
		}
	}
	return nil
}

func executeAutoLink(ctx context.Context, autoLinkOperator *AutoLinkOperator, rows []sqltypes.SQLRow) (*AutoLinkResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	input := utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		for _, row := range rows {
			if !yield(row) {
				break
			}
		}
		return nil
	})

	autoLinkOperator.bindNewContext(ctx)
	autoLinkPlan := autoLinkOperator.Plan
	joinOp := autoLinkOperator.joinOp
	joinOp.SetInput(0, input)

	if autoLinkOperator.hashJoinScanOp != nil {
		sharedItem := autoLinkOperator.hashJoinBuildRows
		sharedItem.once.Do(func() {
			it := autoLinkOperator.hashJoinScanOp.Output()
			for row := range it.Range() {
				sharedItem.rows = append(sharedItem.rows, row)
			}
			sharedItem.err = it.Error()
		})
		if sharedItem.err != nil {
			return nil, sharedItem.err
		}

		joinOp.SetInput(1, utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
			for _, row := range sharedItem.rows {
				if !yield(row) {
					break
				}
			}
			return nil
		}))
	}

	result := &AutoLinkResult{FormulaValues: make(map[string][]any)}
	resultRows := 0
	var currentPrimaryKey any
	var calc *linkCalculator

	it := joinOp.Output()
	for row := range it.Range() {
		// Both join implementations preserve outer-input order and emit all
		// matches for one source row consecutively. LEFT JOIN also emits a row
		// for unmatched sources, so a primary-key change starts the next result.
		primaryKey := row.Gets(0, "_pk")
		if calc == nil || sqltypes.CompareAscNF(primaryKey, currentPrimaryKey) != 0 {
			if calc != nil {
				if err := calc.finish(result); err != nil {
					return nil, err
				}
			}
			resultRows++
			currentPrimaryKey = primaryKey
			calc = newLinkCalculator(autoLinkPlan)
		}
		if err := calc.update(row); err != nil {
			return nil, err
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
	}
	if it.Error() != nil {
		return nil, fmt.Errorf("auto-link operator: %w", it.Error())
	}

	if calc != nil {
		if err := calc.finish(result); err != nil {
			return nil, err
		}
	}
	if resultRows != len(rows) {
		return nil, fmt.Errorf("auto-link operator: expected %d rows, got %d", len(rows), resultRows)
	}

	return result, nil
}
