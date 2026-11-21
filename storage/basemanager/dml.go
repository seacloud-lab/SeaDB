package basemanager

import (
	"sync"

	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const (
	opTypeInsert  = "insert_rows"
	opTypeDelete  = "delete_rows"
	opTypeUpdate  = "update_rows"
	opTypeReplace = "replace_rows"
)

// DMLLog is used to record all DML operations that belong to the same table.
// Operations are recorded only when there are concurrent IndexTask.
type DMLLog struct {
	sync.RWMutex
	// index ID -> index task
	// This records the index creation tasks currently running for this table.
	taskById map[string]*IndexTask
}

func newDMLLog() *DMLLog {
	dmlLog := new(DMLLog)
	dmlLog.taskById = make(map[string]*IndexTask)

	return dmlLog
}

func (dmlLog *DMLLog) Record(op *DMLOperation) {
	for _, task := range dmlLog.taskById {
		task.ops.Enqueue(op)
	}
}

func (dmlLog *DMLLog) HasIndexTask() bool {
	return len(dmlLog.taskById) != 0
}

type IndexTask struct {
	ops   *DMLQueue[*DMLOperation]
	index *Index
}

func newIndexTask(index *Index) *IndexTask {
	task := new(IndexTask)
	task.ops = new(DMLQueue[*DMLOperation])
	task.index = index

	return task
}

// DMLOperation records information about the rows involved in INSERT, UPDATE, and DELETE operations.
type DMLOperation struct {
	OpType   string
	Items    []sqltypes.SQLRow
	NewItems []sqltypes.SQLRow
	// RowPKs holds the exact primary keys of the affected rows; row values
	// expose _pk as float64, which cannot represent every uint64.
	RowPKs []uint64
}

func newDMLOperation(opType string, items, newItems []sqltypes.SQLRow, rowPKs []uint64) *DMLOperation {
	return &DMLOperation{
		OpType:   opType,
		Items:    items,
		NewItems: newItems,
		RowPKs:   rowPKs,
	}
}

type DMLQueue[T any] struct {
	sync.Mutex
	items []T
}

func (q *DMLQueue[T]) Enqueue(item T) {
	q.Lock()
	defer q.Unlock()
	q.items = append(q.items, item)
}
