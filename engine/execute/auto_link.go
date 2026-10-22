package execute

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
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
	Plan          *plan.AutoLinkPlan
	joinOp        Operator
	scanOp        Operator
	dstColumnKeys []string
	tx            kv.Txn
	scanItem      *autoLinkItem
}

func NewAutoLinkOperator(autoLinkPlan *plan.AutoLinkPlan, joinOp, scanOp Operator, dstColumnKeys []string, tx kv.Txn) *AutoLinkOperator {
	return &AutoLinkOperator{
		Plan:          autoLinkPlan,
		joinOp:        joinOp,
		scanOp:        scanOp,
		dstColumnKeys: dstColumnKeys,
		tx:            tx,
	}
}

func (op *AutoLinkOperator) bindNewContext(ctx context.Context) {
	switch joinOp := op.joinOp.(type) {
	case *LoopJoinOp:
		joinOp.ctx, joinOp.tx, joinOp.shouldDiscardTx = ctx, op.tx, false
	case *HashJoinOp:
		joinOp.ctx, joinOp.tx = ctx, op.tx
	}
	if scanOp, ok := op.scanOp.(*TableScanOp); ok {
		scanOp.ctx, scanOp.tx = ctx, op.tx
	}
}

type autoLinkTask struct {
	run func()
}

type autoLinkBatchProcessor struct {
	operators             []*AutoLinkOperator
	sourceMatchColumnKeys []string
	pool                  *worker_pool.WorkerPool
	concurrency           int
}

func newAutoLinkBatchProcessor(operators []*AutoLinkOperator) *autoLinkBatchProcessor {
	processor := &autoLinkBatchProcessor{
		operators:   operators,
		concurrency: min(3, len(operators)),
	}
	matchColumns := make(map[string]struct{}, len(operators))
	scanItems := make(map[string]*autoLinkItem)

	for _, op := range operators {
		// Keep reads on the same transaction when tx is not nil.
		if op.tx != nil {
			processor.concurrency = 1
		}
		columnKey := op.Plan.SrcMatchColumnKey
		if _, exists := matchColumns[columnKey]; !exists {
			matchColumns[columnKey] = struct{}{}
			processor.sourceMatchColumnKeys = append(processor.sourceMatchColumnKeys, columnKey)
		}
		if op.scanItem != nil {
			scanItems[op.Plan.OtherTableID] = op.scanItem
		}
	}
	for _, op := range operators {
		if op.scanOp == nil {
			continue
		}
		scanItem := scanItems[op.Plan.OtherTableID]
		if scanItem == nil {
			scanItem = &autoLinkItem{keys: op.dstColumnKeys}
			scanItems[op.Plan.OtherTableID] = scanItem
		}
		op.scanItem = scanItem
	}

	return processor
}

func (processor *autoLinkBatchProcessor) close() {
	if processor.pool != nil {
		processor.pool.Shutdown()
		processor.pool = nil
	}
}

type autoLinkItem struct {
	once sync.Once
	rows []sqltypes.SQLRow
	err  error
	keys []string
}

func autoLinkOutput(ctx context.Context, autoLinkOperators []*AutoLinkOperator,
	input utils.Iter[sqltypes.SQLRow], fields []*ast.SelectField,
	satisfy func(sqltypes.SQLRow) bool) utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		processor := newAutoLinkBatchProcessor(autoLinkOperators)
		defer processor.close()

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

	// The checker registers source matching columns as reused columns. Populate
	// their cache slots on this goroutine before publishing rows to workers;
	// tasks can then share the original rows without lazy cache writes or copies.
	for _, row := range rows {
		for _, columnKey := range processor.sourceMatchColumnKeys {
			row.Get(columnKey)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if processor.pool == nil {
		processor.pool = worker_pool.NewWorkerPool(processor.concurrency, func(_ context.Context, task worker_pool.Task) error {
			task.(autoLinkTask).run()
			return nil
		}, nil)
	}

	type result struct {
		index  int
		values []*sqltypes.SQLSlice
		err    error
	}

	results := make(chan result, len(autoLinkOperators))

	submit := func(i int) {
		autoLinkOperator := autoLinkOperators[i]
		task := autoLinkTask{run: func() {
			taskResult := result{index: i}
			defer func() {
				if err := recover(); err != nil {
					taskResult.err = fmt.Errorf("auto-link task panicked: %v\n%s", err, debug.Stack())
				}
				if taskResult.err != nil {
					cancel()
				}
				results <- taskResult
			}()
			taskResult.values, taskResult.err = executeAutoLink(ctx, autoLinkOperator, rows)
		}}

		if err := processor.pool.Enqueue(task); err != nil {
			cancel()
			results <- result{
				index: i,
				err:   err,
			}
		}
	}

	values := make([][]*sqltypes.SQLSlice, len(autoLinkOperators))
	// Keep only a bounded window in flight rather than filling the pool's
	// fixed-size queue with every auto-link column of a wide table.
	next := 0
	for next < processor.concurrency {
		submit(next)
		next++
	}

	var err error
	for range autoLinkOperators {
		result := <-results
		if result.err != nil && err == nil {
			err = result.err
		}
		values[result.index] = result.values
		if next < len(autoLinkOperators) {
			submit(next)
			next++
		}
	}
	if err != nil {
		return err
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

	if autoLinkOperator.scanOp != nil {
		sharedItem := autoLinkOperator.scanItem
		sharedItem.once.Do(func() {
			it := autoLinkOperator.scanOp.Output()
			for row := range it.Range() {
				// The scan registers these columns as reused columns. Initialize
				// their cache slots once before sharing the original row with joins.
				for _, key := range sharedItem.keys {
					row.Get(key)
				}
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
			return nil, context.Canceled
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
