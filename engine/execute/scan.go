package execute

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"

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
	tx           fkv.Txn
	user         *utils.UserInfo
}

func NewTableScanOp(plan *plan.TableScanOp, ctx context.Context, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *TableScanOp {
	op := new(TableScanOp)
	op.initBasicOperator(ctx)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns
	op.tx = tx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *TableScanOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		skippedCount := int64(0)

		if op.tx == nil {
			var err error
			op.tx, err = op.kvBase.NewReadTx()
			if err != nil {
				return fmt.Errorf("failed to start read tx: %w", err)
			}
			defer op.tx.Close()
		}

		cal, _ := formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer cal.Close()

		kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if errors.Is(err, bm.ErrTableNotExist) {
			return nil
		} else if err != nil {
			return fmt.Errorf("table scan operator: %w", err)
		}

		chunkedColumnIndex := buildChunkedColumnIndex(kvTable, op.queryColumns.RefColumns)
		rowMeta := kvTable.NewKVRowMeta(op.queryColumns.ReusedColumnIndex, chunkedColumnIndex)
		it := kvTable.ScanKVRows(rowMeta, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for kvRow := range it.Range() {
			if skippedCount < op.plan.Offset {
				skippedCount++
				continue
			}

			row := sqltypes.SQLRow(kvRow)

			if cal != nil {
				cal.Calc(row, nil, formula.FilterMode)
			}
			if !op.satisfy(op.plan.Filter, row) {
				continue
			}

			if cal != nil {
				cal.Calc(row, nil, formula.CalculateMode)
			}

			evalExprs(row, op.plan.SelectList)

			if !yield(row) {
				return nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("table scan operator: %w", it.Error())
		}

		return nil
	})
}

type ParallelTableScanOp struct {
	basicOperator
	plan *plan.ParallelTableScanOp

	kvBase       *bm.Base
	queryColumns *sqltypes.QueryColumns
	tx           fkv.Txn
	user         *utils.UserInfo
}

type ParallelRange struct {
	begin []byte
	end   []byte
}

func NewParallelTableScanOp(plan *plan.ParallelTableScanOp, ctx context.Context, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *ParallelTableScanOp {
	op := new(ParallelTableScanOp)
	op.initBasicOperator(ctx)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns
	op.tx = tx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *ParallelTableScanOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		it := utils.Chain(
			op.emitRange(),
			utils.StableParallel(op.scanRange(), 4),
		)
		it = utils.Interrupt(it, op.ctx)
		for rows := range it.Range() {
			for _, row := range rows {
				if !yield(row) {
					return nil
				}
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("parallel table scan operator: %w", it.Error())
		}
		return nil
	})
}

func (op *ParallelTableScanOp) emitRange() utils.Iter[ParallelRange] {
	return utils.NewIter(func(yield func(ParallelRange) bool) error {
		if op.tx == nil {
			var err error
			op.tx, err = op.kvBase.NewReadTx()
			if err != nil {
				return fmt.Errorf("failed to start read tx: %w", err)
			}
			defer op.tx.Close()
		}

		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			return fmt.Errorf("table scan operator: %w", err)
		}
		keys, err := table.SplitRowRanges(op.tx)
		if err != nil {
			return fmt.Errorf("failed to split row ranges: %w", err)
		}
		for i := 0; i < len(keys)-1; i++ {
			r := ParallelRange{
				begin: keys[i],
				end:   keys[i+1],
			}
			if !yield(r) {
				return nil
			}
		}

		return nil
	})
}

func (op *ParallelTableScanOp) scanRange() utils.ConcurrentPipe[ParallelRange, []sqltypes.SQLRow] {
	return utils.NewPipe(func(it iter.Seq[ParallelRange], yield func([]sqltypes.SQLRow) bool) error {
		// The code in this function runs in parallel.

		tx, err := op.kvBase.NewReadTx()
		if err != nil {
			return fmt.Errorf("failed to start read tx: %w", err)
		}
		defer tx.Close()

		cal, _ := formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer cal.Close()

		table, err := op.kvBase.GetTableByID(op.plan.TableID, false, tx)
		if err != nil {
			return fmt.Errorf("table scan operator: %w", err)
		}

		chunkedColumnIndex := buildChunkedColumnIndex(table, op.queryColumns.RefColumns)
		rowMeta := table.NewKVRowMeta(op.queryColumns.ReusedColumnIndex, chunkedColumnIndex)
		for r := range it {
			kvRows, err := table.ReadRowRange(r.begin, r.end, rowMeta, tx)
			if err != nil {
				return fmt.Errorf("failed to read row range: %w", err)
			}
			var rows []sqltypes.SQLRow
			for _, kvRow := range kvRows {
				row := sqltypes.SQLRow(kvRow)

				if cal != nil {
					cal.Calc(row, nil, formula.FilterMode)
				}
				if !op.satisfy(op.plan.Filter, row) {
					continue
				}
				if cal != nil {
					cal.Calc(row, nil, formula.CalculateMode)
				}

				evalExprs(row, op.plan.SelectList)

				rows = append(rows, row)
			}
			if !yield(rows) {
				return nil
			}
		}

		return nil
	})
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
	rowMeta      *sqltypes.KVRowMeta

	tx      fkv.Txn
	kvTable *bm.Table
	cal     *formula.Calculator
	cmp     func(v1, v2 interface{}) int
	user    *utils.UserInfo
}

func NewIndexScanOp(plan *plan.IndexScanOp, ctx context.Context, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *IndexScanOp {
	op := new(IndexScanOp)
	op.initBasicOperator(ctx)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns

	op.tx = tx
	op.user, _ = ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	return op
}

func (op *IndexScanOp) Output() utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		if op.tx == nil {
			var err error
			op.tx, err = op.kvBase.NewReadTx()
			if err != nil {
				return fmt.Errorf("failed to start read tx: %w", err)
			}
			defer op.tx.Close()
		}

		kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
		if err != nil {
			return fmt.Errorf("index scan operator: kv table %s not found: %w", op.plan.TableID, err)
		}
		op.kvTable = kvTable

		kvIndex, ok := kvTable.Indexes[op.plan.IndexID]
		if !ok {
			return fmt.Errorf("index scan operator: index %s not found in table %s", op.plan.IndexID, op.plan.TableName)
		}

		chunkedColumnIndex := buildChunkedColumnIndex(kvTable, op.queryColumns.RefColumns)
		op.rowMeta = kvTable.NewKVRowMeta(op.queryColumns.ReusedColumnIndex, chunkedColumnIndex)

		if op.plan.Descending {
			op.cmp = sqltypes.CompareDescNL
		} else {
			op.cmp = sqltypes.CompareAscNF
		}

		op.cal, _ = formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
		defer op.cal.Close()

		err = op.scanIndex(kvIndex, yield)
		if err != nil {
			return fmt.Errorf("index scan operator: %w", err)
		}

		return nil
	})
}

func (op *IndexScanOp) scanIndex(kvIndex *bm.Index, yield func(sqltypes.SQLRow) bool) error {
	var (
		pkeys        []uint64
		prefixValues []any
	)

	for i := 0; i < len(op.plan.IndexQuals)-1; i++ {
		qual, ok := op.plan.IndexQuals[i].(*plan.EqualQual)
		if !ok {
			return fmt.Errorf("invalid index qual")
		} else if len(qual.Values) != 1 {
			return fmt.Errorf("invalid index qual")
		}
		prefixValues = append(prefixValues, qual.Values[0])
	}

	i := len(op.plan.IndexQuals) - 1
	switch x := op.plan.IndexQuals[i].(type) {
	// EuqalQual is the most simple case, which looks up the dcIndex and
	// kvIndex for the equal value and outputs the rows.
	case *plan.EqualQual:
		for _, value := range x.Values {
			startValues := append(prefixValues, value)
			if kvIndex.IsPrimaryKey() {
				it := kvIndex.ScanPrimaryKey(op.rowMeta, startValues, false, op.tx)
				it = utils.Interrupt(it, op.ctx)
				for row := range it.Range() {
					if op.cmp(value, row.PrimaryKey()) != 0 {
						break
					}
					if op.writeKVRows(yield, row) {
						return nil
					}
				}
				if it.Error() != nil {
					return fmt.Errorf("failed to scan index values: %w", it.Error())
				}
			} else {
				it := kvIndex.Scan(startValues, false, op.tx)
				it = utils.Interrupt(it, op.ctx)
				for item := range it.Range() {
					if op.compareValues(item, startValues) != 0 {
						break
					}
					pkeys = append(pkeys, item.Key)
				}
				if it.Error() != nil {
					return fmt.Errorf("failed to scan index values: %w", it.Error())
				}

				if len(pkeys) >= vectorizedFetchRows {
					kvRows, err := op.fetchRows(pkeys)
					if err != nil {
						return err
					}
					if op.writeKVRows(yield, kvRows...) {
						return nil
					}
					pkeys = nil
				}
			}
		}
		if len(pkeys) > 0 {
			kvRows, err := op.fetchRows(pkeys)
			if err != nil {
				return err
			}
			if op.writeKVRows(yield, kvRows...) {
				return nil
			}
		}

	// RangeQual merges the rows from dcIndex and kvIndex, and outputs the
	// rows that match the range condition.
	case *plan.RangeQual:
		var start, end any
		if !op.plan.Descending {
			start, end = x.Lower, x.Upper
		} else {
			start, end = x.Upper, x.Lower
		}

		startValues := prefixValues
		if start != nil {
			startValues = append(startValues, start)
		}

		if kvIndex.IsPrimaryKey() {
			it := kvIndex.ScanPrimaryKey(op.rowMeta, startValues, op.plan.Descending, op.tx)
			it = utils.Interrupt(it, op.ctx)
			for row := range it.Range() {
				if end != nil && op.cmp(row.PrimaryKey(), end) > 0 {
					break
				}
				if op.writeKVRows(yield, row) {
					return nil
				}
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index values: %w", it.Error())
			}
		} else {
			it := kvIndex.Scan(startValues, op.plan.Descending, op.tx)
			it = utils.Interrupt(it, op.ctx)
			for item := range it.Range() {
				if op.compareValues(item, prefixValues) != 0 {
					break
				}
				i := len(op.plan.ColumnKeys) - 1
				v := item.Value[op.plan.ColumnKeys[i]]
				if end != nil && op.cmp(v, end) > 0 {
					break
				}
				pkeys = append(pkeys, item.Key)

				if len(pkeys) >= vectorizedFetchRows {
					kvRows, err := op.fetchRows(pkeys)
					if err != nil {
						return err
					}
					if op.writeKVRows(yield, kvRows...) {
						return nil
					}
					pkeys = nil
				}
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index: %w", it.Error())
			}
			if len(pkeys) > 0 {
				kvRows, err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
				if op.writeKVRows(yield, kvRows...) {
					return nil
				}
			}
		}

	// LikeQual select rows that match the prefix condition.
	case *plan.LikeQual:
		startValues := append(prefixValues, x.Value)
		it := kvIndex.Scan(startValues, op.plan.Descending, op.tx)
		it = utils.Interrupt(it, op.ctx)
		for item := range it.Range() {
			if op.compareValues(item, prefixValues) != 0 {
				break
			}
			i := len(op.plan.ColumnKeys) - 1
			v, _ := item.Value[op.plan.ColumnKeys[i]].(string)
			if !strings.HasPrefix(v, x.Value) {
				break
			}
			pkeys = append(pkeys, item.Key)

			if len(pkeys) >= vectorizedFetchRows {
				kvRows, err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
				if op.writeKVRows(yield, kvRows...) {
					return nil
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			kvRows, err := op.fetchRows(pkeys)
			if err != nil {
				return err
			}
			if op.writeKVRows(yield, kvRows...) {
				return nil
			}
		}

	// SliceQual selects rows that match the slice condition.
	case *plan.SliceQual:
		kvRowPKs := make(map[uint64]struct{})
		for _, value := range x.Values {
			it := kvIndex.Scan([]any{value}, op.plan.Descending, op.tx)
			it = utils.Interrupt(it, op.ctx)
			for item := range it.Range() {
				if op.compareValues(item, prefixValues) != 0 {
					break
				}
				i := len(op.plan.ColumnKeys) - 1
				v := item.Value[op.plan.ColumnKeys[i]]
				if op.cmp(v, value) != 0 {
					break
				}
				kvRowPKs[item.Key] = struct{}{}
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index: %w", it.Error())
			}
		}

		for pkey := range kvRowPKs {
			pkeys = append(pkeys, pkey)

			if len(pkeys) >= vectorizedFetchRows {
				kvRows, err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
				if op.writeKVRows(yield, kvRows...) {
					return nil
				}
				pkeys = nil
			}
		}
		if len(pkeys) > 0 {
			kvRows, err := op.fetchRows(pkeys)
			if err != nil {
				return err
			}
			if op.writeKVRows(yield, kvRows...) {
				return nil
			}
		}
	}

	return nil
}

func (op *IndexScanOp) compareValues(item *bm.IndexItem, values []any) int {
	for i, value := range values {
		key := op.plan.ColumnKeys[i]
		c := op.cmp(item.Value[key], value)
		if c != 0 {
			return c
		}
	}
	return 0
}

func (op *IndexScanOp) fetchRows(pkeys []uint64) ([]*sqltypes.KVRow, error) {
	kvRows, err := op.kvTable.ReadRows(pkeys, op.rowMeta, op.tx)
	if err != nil {
		return nil, fmt.Errorf("failed to read row: %w", err)
	}
	return kvRows, nil
}

func (op *IndexScanOp) writeKVRows(yield func(sqltypes.SQLRow) bool, kvRows ...*sqltypes.KVRow) bool {
	for _, kvRow := range kvRows {
		row := sqltypes.SQLRow(kvRow)

		if op.cal != nil {
			op.cal.Calc(row, nil, formula.FilterMode)
		}
		if !op.satisfy(op.plan.Filter, row) {
			continue
		}

		if op.cal != nil {
			op.cal.Calc(row, nil, formula.CalculateMode)
		}

		evalExprs(row, op.plan.SelectList)

		if !yield(row) {
			return true
		}
	}
	return false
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

func buildChunkedColumnIndex(table *bm.Table, refColumns []string) map[string]int {
	chunkedColumnIndex := make(map[string]int)
	i := 0
	for _, key := range refColumns {
		column, ok := table.ColumnsByKey[key]
		if ok && column.NeedChunk() {
			chunkedColumnIndex[key] = i
			i++
		}
	}

	return chunkedColumnIndex
}
