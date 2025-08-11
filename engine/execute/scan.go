package execute

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"
)

// TableScanOp output rows of a table, with formulas calculated and filters
// applied. Rows from dtable cache and kv store are mixed together, but
// duplicated rows from kv store are dropped. The output rows will be the type
// of *sqltypes.DCRow or *sqltypes.KVRow, unless JOINs will be performed later.
type TableScanOp struct {
	basicOperator
	plan *plan.TableScanOp

	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns
	rtx          *fkv.RTX
	user         *utils.UserInfo
}

func NewTableScanOp(plan *plan.TableScanOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, rtx *fkv.RTX) *TableScanOp {
	op := new(TableScanOp)
	op.initBasicOperator(ctx, wg)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns
	op.rtx = rtx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *TableScanOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *TableScanOp) start() {
	defer op.close("table scan operator")
	skippedCount := int64(0)
	// Waiting for the link-formulas to be calculated via duckdb.
	if op.input != nil {
		<-op.input
	}

	if op.rtx == nil {
		var err error
		op.rtx, err = op.kvBase.NewReadTx()
		if err != nil {
			op.err = fmt.Errorf("failed to start read tx: %w", err)
			return
		}
		defer op.rtx.Close()
	}

	var cal *formula.Calculator
	if !op.plan.DisableCalc {
		cal, _ = formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer cal.Close()
	}

	kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.rtx)
	if errors.Is(err, bm.ErrTableNotExist) {
		return
	} else if err != nil {
		op.err = fmt.Errorf("table scan operator: %w", err)
		return
	}

	it, err := kvTable.NewIterator(true, op.rtx)
	if err != nil {
		op.err = fmt.Errorf("table scan operator: %w", err)
		return
	}
	defer it.Close()

	for it.Seek(0); it.Valid(); it.Next() {
		if skippedCount < op.plan.Offset {
			skippedCount++
			continue
		}

		item, err := it.Item()
		if err != nil {
			op.err = fmt.Errorf("table scan operator: %w", err)
			return
		}
		row := sqltypes.SQLRow(item.Value)

		if cal != nil {
			cal.Calc(row, nil, formula.FilterMode)
		}
		if !op.satisfy(op.plan.Filter, row) {
			continue
		}

		if cal != nil {
			cal.Calc(row, nil, formula.CalculateMode)
		}

		row.Set("_pk", float64(row.PrimaryKey()))

		jointRow := sqltypes.NewJointRow()
		jointRow.AddChild(op.plan.JoinIndex, row)
		row = jointRow

		evalExprs(row, op.plan.SelectList)
		err = op.writeRow(row)
		if err != nil {
			op.err = fmt.Errorf("table scan operator: %w", err)
			return
		}
	}
}

// IndexScanOp has the same function as TableScanOp, and it can take the
// advantage of existing indexes. Rows from dtable cache will be indexed on the
// fly. IndexQual defines the index access method, only RangeQual and LikeQual
// can output rows with specific order.
type IndexScanOp struct {
	basicOperator
	plan *plan.IndexScanOp

	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns

	rtx     *fkv.RTX
	kvTable *bm.Table
	cal     *formula.Calculator
	cmp     func(v1, v2 interface{}) int
	user    *utils.UserInfo
}

func NewIndexScanOp(plan *plan.IndexScanOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, rtx *fkv.RTX) *IndexScanOp {
	op := new(IndexScanOp)
	op.initBasicOperator(ctx, wg)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns

	op.rtx = rtx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *IndexScanOp) Start() {
	op.wg.Add(1)
	go op.start()
}

func (op *IndexScanOp) start() {
	defer op.close("index scan operator")

	// Waiting for the link-formulas to be calculated via duckdb.
	if op.input != nil {
		<-op.input
	}

	var err error
	if op.rtx == nil {
		op.rtx, err = op.kvBase.NewReadTx()
		if err != nil {
			op.err = fmt.Errorf("failed to start read tx: %w", err)
			return
		}
		defer op.rtx.Close()
	}

	kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.rtx)
	if err != nil {
		op.err = fmt.Errorf("index scan operator: kv table %s not found: %w", op.plan.TableID, err)
		return
	}
	op.kvTable = kvTable

	kvIndex, ok := kvTable.Indexes[op.plan.IndexID]
	if !ok {
		op.err = fmt.Errorf("index scan operator: index %s not found in table %s", op.plan.IndexID, op.plan.TableName)
		return
	}
	it, err := kvIndex.NewIterator(nil, op.plan.Descending, op.rtx)
	if err != nil {
		op.err = fmt.Errorf("index scan operator: failed to create index iterator: %w", err)
		return
	}
	defer it.Close()

	if op.plan.Descending {
		op.cmp = sqltypes.CompareDescNL
	} else {
		op.cmp = sqltypes.CompareAscNL
	}

	if !op.plan.DisableCalc {
		op.cal, _ = formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer op.cal.Close()
	}

	err = op.scanIndex(it)
	if err != nil {
		op.err = fmt.Errorf("index scan operator: %w", err)
		return
	}
}

func (op *IndexScanOp) scanIndex(it *bm.IndexIter) error {
	switch x := op.plan.IndexQual.(type) {
	// EuqalQual is the most simple case, which looks up the dcIndex and
	// kvIndex for the equal value and outputs the rows.
	case *plan.EqualQual:
		for _, value := range x.Values {
			for it.Seek([]interface{}{value}); it.Valid(); it.Next() {
				item, err := it.Item()
				if err != nil {
					return fmt.Errorf("failed to get index item: %w", err)
				}
				v := item.Value[op.plan.ColumnKey]
				if op.cmp(v, value) != 0 {
					break
				}

				err = op.writeKVRow(item.Key)
				if err != nil {
					return err
				}
			}
		}

	// RangeQual merges the rows from dcIndex and kvIndex, and outputs the
	// rows that match the range condition.
	case *plan.RangeQual:
		lo, up := x.Lower, x.Upper
		if op.plan.Descending {
			lo, up = up, lo
		}

		err := it.Seek(nil)
		if err != nil {
			return fmt.Errorf("failed to seek index iterator: %w", err)
		}

		if lo != nil {
			err = it.Seek([]interface{}{lo})
			if err != nil {
				return fmt.Errorf("failed to seek index iterator: %w", err)
			}
		}

		// The RangeQual is required to output rows in the ascending (NULLs
		// LAST) or descending (NULLs LAST) order. But the index iterator may
		// cross NULLs at first. So we mannually twist the order.
		var nullsCrossed bool
		if !op.plan.Descending && lo == nil {
			for ; it.Valid(); it.Next() {
				item, err := it.Item()
				if err != nil {
					return fmt.Errorf("failed to get index item: %w", err)
				}
				v2 := item.Value[op.plan.ColumnKey]

				if !sqltypes.IsNull(v2) {
					break
				}

				nullsCrossed = true
			}
		}

		for ; it.Valid(); it.Next() {
			item, err := it.Item()
			if err != nil {
				return fmt.Errorf("failed to get index item: %w", err)
			}
			v := item.Value[op.plan.ColumnKey]

			if up != nil && op.cmp(v, up) > 0 {
				break
			}

			err = op.writeKVRow(item.Key)
			if err != nil {
				return err
			}
		}

		if nullsCrossed && up == nil {
			err = it.Seek(nil)
			if err != nil {
				return fmt.Errorf("failed to seek index iterator: %w", err)
			}
			for ; it.Valid(); it.Next() {
				item, err := it.Item()
				if err != nil {
					return fmt.Errorf("failed to get index item: %w", err)
				}
				v := item.Value[op.plan.ColumnKey]

				if !sqltypes.IsNull(v) {
					break
				}

				err = op.writeKVRow(item.Key)
				if err != nil {
					return err
				}
			}
		}

	// LikeQual select rows that match the prefix condition.
	case *plan.LikeQual:
		it.Seek([]interface{}{x.Value})

		for ; it.Valid(); it.Next() {
			item, err := it.Item()
			if err != nil {
				return fmt.Errorf("failed to get index item: %w", err)
			}
			v, _ := item.Value[op.plan.ColumnKey].(string)

			if !strings.HasPrefix(v, x.Value) {
				break
			}

			err = op.writeKVRow(item.Key)
			if err != nil {
				return err
			}
		}

	// SliceQual selects rows that match the slice condition.
	case *plan.SliceQual:
		kvRowPKs := make(map[uint64]struct{})
		for _, value := range x.Values {
			for it.Seek([]interface{}{value}); it.Valid(); it.Next() {
				item, err := it.Item()
				if err != nil {
					return fmt.Errorf("failed to get index item: %w", err)
				}
				v := item.Value[op.plan.ColumnKey]
				if op.cmp(v, value) == 0 {
					kvRowPKs[item.Key] = struct{}{}
				}
			}
		}

		for key := range kvRowPKs {
			err := op.writeKVRow(key)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (op *IndexScanOp) writeKVRow(key uint64) error {
	kvRow, err := op.kvTable.ReadRow(key, true, op.rtx)
	if err != nil {
		return fmt.Errorf("failed to read row: %w", err)
	}
	row := sqltypes.SQLRow(kvRow)

	if op.cal != nil {
		op.cal.Calc(row, nil, formula.FilterMode)
	}
	if !op.satisfy(op.plan.Filter, row) {
		return nil
	}

	if op.cal != nil {
		op.cal.Calc(row, nil, formula.CalculateMode)
	}

	row.Set("_pk", float64(row.PrimaryKey()))

	jointRow := sqltypes.NewJointRow()
	jointRow.AddChild(op.plan.JoinIndex, row)
	row = jointRow

	evalExprs(row, op.plan.SelectList)
	err = op.writeRow(row)
	if err != nil {
		return err
	}

	return nil
}

func evalExprs(row sqltypes.SQLRow, fields []*ast.SelectField) {
	for _, field := range fields {
		if field.WildCard != nil {
			continue
		}
		if _, ok := field.Expr.(*ast.ColumnNameExpr); ok {
			continue
		}
		if _, ok := field.Expr.(ast.AggFuncNode); ok {
			continue
		}

		key := field.Expr.Text()

		if _, val, err := field.Expr.Eval(row); err == nil {
			row.Set(key, val)
		}
	}
}
