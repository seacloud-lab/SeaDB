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
	tx           fkv.Txn
	user         *utils.UserInfo
}

func NewTableScanOp(plan *plan.TableScanOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *TableScanOp {
	op := new(TableScanOp)
	op.initBasicOperator(ctx, wg)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns
	op.tx = tx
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

	if op.tx == nil {
		var err error
		op.tx, err = op.kvBase.NewReadTx()
		if err != nil {
			op.err = fmt.Errorf("failed to start read tx: %w", err)
			return
		}
		defer op.tx.Close()
	}

	cal, _ := formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
	defer cal.Close()

	kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
	if errors.Is(err, bm.ErrTableNotExist) {
		return
	} else if err != nil {
		op.err = fmt.Errorf("table scan operator: %w", err)
		return
	}

	chunkedColumnIndex := buildChunkedColumnIndex(kvTable, op.queryColumns.RefColumns)
	it := kvTable.ScanKVRows(op.queryColumns.ReusedColumnIndex, chunkedColumnIndex, op.tx)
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
		err = op.writeRow(row)
		if err != nil {
			op.err = fmt.Errorf("table scan operator: %w", err)
			return
		}
	}
	if it.Error() != nil {
		op.err = fmt.Errorf("table scan operator: %w", it.Error())
		return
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

// IndexScanOp has the same function as TableScanOp, and it can take the
// advantage of existing indexes. Rows from dtable cache will be indexed on the
// fly. IndexQual defines the index access method, only RangeQual and LikeQual
// can output rows with specific order.
type IndexScanOp struct {
	basicOperator
	plan *plan.IndexScanOp

	kvBase             *bm.Base
	queryColumns       *sqltypes.QueryColumns
	chunkedColumnIndex map[string]int

	tx      fkv.Txn
	kvTable *bm.Table
	cal     *formula.Calculator
	cmp     func(v1, v2 interface{}) int
	user    *utils.UserInfo
}

func NewIndexScanOp(plan *plan.IndexScanOp, ctx context.Context, wg *sync.WaitGroup, kvBase *bm.Base, queryColumns *sqltypes.QueryColumns, tx fkv.Txn) *IndexScanOp {
	op := new(IndexScanOp)
	op.initBasicOperator(ctx, wg)

	op.plan = plan
	op.kvBase = kvBase
	op.queryColumns = queryColumns

	op.tx = tx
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
	if op.tx == nil {
		op.tx, err = op.kvBase.NewReadTx()
		if err != nil {
			op.err = fmt.Errorf("failed to start read tx: %w", err)
			return
		}
		defer op.tx.Close()
	}

	kvTable, err := op.kvBase.GetTableByID(op.plan.TableID, false, op.tx)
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

	op.chunkedColumnIndex = buildChunkedColumnIndex(kvTable, op.queryColumns.RefColumns)

	if op.plan.Descending {
		op.cmp = sqltypes.CompareDescNL
	} else {
		op.cmp = sqltypes.CompareAscNF
	}

	op.cal, _ = formula.NewCalculator(op.kvBase, op.plan.TableName, op.queryColumns.RefColumns, op.queryColumns.FilterColumns, op.user)
	defer op.cal.Close()

	err = op.scanIndex(kvIndex)
	if err != nil {
		op.err = fmt.Errorf("index scan operator: %w", err)
		return
	}
}

func (op *IndexScanOp) scanIndex(kvIndex *bm.Index) error {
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
				it := kvIndex.ScanPrimaryKey(op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, startValues, false, op.tx)
				for row := range it.Range() {
					if op.cmp(value, row.PrimaryKey()) != 0 {
						break
					}
					err := op.writeKVRow(row)
					if err != nil {
						return err
					}
				}
				if it.Error() != nil {
					return fmt.Errorf("failed to scan index values: %w", it.Error())
				}
			} else {
				it := kvIndex.Scan(startValues, false, op.tx)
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
					err := op.fetchRows(pkeys)
					if err != nil {
						return err
					}
					pkeys = nil
				}
			}
		}
		if len(pkeys) > 0 {
			err := op.fetchRows(pkeys)
			if err != nil {
				return err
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
			it := kvIndex.ScanPrimaryKey(op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, startValues, op.plan.Descending, op.tx)
			for row := range it.Range() {
				if end != nil && op.cmp(row.PrimaryKey(), end) > 0 {
					break
				}
				err := op.writeKVRow(row)
				if err != nil {
					return err
				}
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index values: %w", it.Error())
			}
		} else {
			it := kvIndex.Scan(startValues, op.plan.Descending, op.tx)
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
					err := op.fetchRows(pkeys)
					if err != nil {
						return err
					}
					pkeys = nil
				}
			}
			if it.Error() != nil {
				return fmt.Errorf("failed to scan index: %w", it.Error())
			}
			if len(pkeys) > 0 {
				err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
			}
		}

	// LikeQual select rows that match the prefix condition.
	case *plan.LikeQual:
		startValues := append(prefixValues, x.Value)
		it := kvIndex.Scan(startValues, op.plan.Descending, op.tx)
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
				err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
				pkeys = nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan index: %w", it.Error())
		}

		if len(pkeys) > 0 {
			err := op.fetchRows(pkeys)
			if err != nil {
				return err
			}
		}

	// SliceQual selects rows that match the slice condition.
	case *plan.SliceQual:
		kvRowPKs := make(map[uint64]struct{})
		for _, value := range x.Values {
			it := kvIndex.Scan([]any{value}, op.plan.Descending, op.tx)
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
				err := op.fetchRows(pkeys)
				if err != nil {
					return err
				}
				pkeys = nil
			}
		}
		if len(pkeys) > 0 {
			err := op.fetchRows(pkeys)
			if err != nil {
				return err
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

func (op *IndexScanOp) fetchRows(pkeys []uint64) error {
	kvRows, err := op.kvTable.ReadRows(pkeys, op.queryColumns.ReusedColumnIndex, op.chunkedColumnIndex, op.tx)
	if err != nil {
		return fmt.Errorf("failed to read row: %w", err)
	}

	for _, kvRow := range kvRows {
		err := op.writeKVRow(kvRow)
		if err != nil {
			return err
		}
	}

	return nil
}

func (op *IndexScanOp) writeKVRow(kvRow *sqltypes.KVRow) error {
	if kvRow == nil {
		return nil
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

	evalExprs(row, op.plan.SelectList)
	err := op.writeRow(row)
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
