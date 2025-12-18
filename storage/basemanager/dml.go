package basemanager

import (
	"sync"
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

func (dmlLog *DMLLog) Record(op *Operation) {
	for _, task := range dmlLog.taskById {
		task.ops.Enqueue(op)
	}
}

type IndexTask struct {
	ops   *DMLQueue[*Operation]
	index *Index
}

func newIndexTask(index *Index) *IndexTask {
	task := new(IndexTask)
	task.ops = new(DMLQueue[*Operation])
	task.index = index

	return task
}

// Operation records information about the rows involved in INSERT, UPDATE, and DELETE operations.
type Operation struct {
	OpType   string
	Items    []*Item
	NewItems []*Item
}

func newOperation(opType string, items []*Item, newItems []*Item) *Operation {
	return &Operation{
		OpType:   opType,
		Items:    items,
		NewItems: newItems,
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
