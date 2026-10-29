package execute

import (
	"context"
	"fmt"
	"sync"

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
		if buildRows == nil {
			buildRows = buildRowsByTable[op.Plan.OtherTableID]
			if buildRows == nil {
				buildRows = &autoLinkHashJoinBuildRows{}
			}
		}

		buildRowsByTable[op.Plan.OtherTableID] = buildRows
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
	satisfy func(sqltypes.SQLRow) bool) utils.Iter[sqltypes.SQLRow] {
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
				if !satisfy(row) {
					continue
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

func (processor *autoLinkBatchProcessor) fillAutoLinks(ctx context.Context, rows []sqltypes.SQLRow) error {
	autoLinkOperators := processor.operators
	if len(rows) == 0 || len(autoLinkOperators) == 0 {
		return nil
	}

	values := make([][]*sqltypes.SQLSlice, len(autoLinkOperators))
	for i, operator := range autoLinkOperators {
		result, err := executeAutoLink(ctx, operator, rows)
		if err != nil {
			return err
		}
		values[i] = result
	}

	for i, autoLinkOperator := range autoLinkOperators {
		for j, row := range rows {
			row.Set(autoLinkOperator.Plan.ColumnKey, values[i][j])
		}
	}
	return nil
}

func executeAutoLink(ctx context.Context, autoLinkOperator *AutoLinkOperator, rows []sqltypes.SQLRow) ([]*sqltypes.SQLSlice, error) {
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

	values := make([]*sqltypes.SQLSlice, 0, len(rows))
	var currentPrimaryKey any
	var agg *ast.AggListFuncExpr

	it := joinOp.Output()
	for row := range it.Range() {
		// Both join implementations preserve outer-input order and emit all
		// matches for one source row consecutively. LEFT JOIN also emits a row
		// for unmatched sources, so a primary-key change starts the next result.
		primaryKey := row.Gets(0, "_pk")
		if agg == nil || sqltypes.CompareAscNF(primaryKey, currentPrimaryKey) != 0 {
			if agg != nil {
				values = append(values, agg.Result())
			}
			currentPrimaryKey = primaryKey
			columnNameExpr := &ast.ColumnNameExpr{
				Key:       autoLinkPlan.DisplayColumnKey,
				Name:      autoLinkPlan.DisplayColumnName,
				Kind:      autoLinkPlan.DisplayColumnKind,
				JoinIndex: 1,
			}
			agg = &ast.AggListFuncExpr{
				Expr: columnNameExpr,
			}
		}
		if err := agg.Update(row); err != nil {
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

	if agg != nil {
		values = append(values, agg.Result())
	}
	if len(values) != len(rows) {
		return nil, fmt.Errorf("auto-link operator: expected %d rows, got %d", len(rows), len(values))
	}

	return values, nil
}
