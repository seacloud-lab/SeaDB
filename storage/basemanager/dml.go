package basemanager

import (
	"runtime/debug"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	opTypeInsert = "insert_rows"
	opTypeDelete = "delete_rows"
	opTypeUpdate = "update_rows"

	dmlTaskCleanupTTL = 1 * time.Hour
	dmlTaskExpireTime = 600
)

// DMLLog is used to record all DML operations that belong to the same table.
type DMLLog struct {
	sync.RWMutex
	taskById map[string]*IndexTask
}

func newDMLLog() *DMLLog {
	dmlLog := new(DMLLog)
	dmlLog.taskById = make(map[string]*IndexTask)

	return dmlLog
}

func (dmlLog *DMLLog) Record(op *Operation) {
	for _, task := range dmlLog.taskById {
		if task.done {
			continue
		}
		task.ops.Enqueue(op)
	}
}

func (dmlLog *DMLLog) GetIndexContains(columnKey string) []*Index {
	var indexes []*Index
	for _, task := range dmlLog.taskById {
		index := task.index
		for _, key := range index.ColumnKeys {
			if key == columnKey {
				indexes = append(indexes, index)
				break
			}
		}
	}
	return indexes
}

type IndexTask struct {
	done       bool
	expireTime int64
	index      *Index
	ops        *DMLQueue[*Operation]
}

func newIndexTask(index *Index) *IndexTask {
	task := new(IndexTask)
	task.index = index
	task.ops = new(DMLQueue[*Operation])

	return task
}

// Operation records information about the rows involved in INSERT, UPDATE, and DELETE operations.
type Operation struct {
	OpType string
	Items  []*Item
}

func newOperation(opType string, items []*Item) *Operation {
	return &Operation{
		OpType: opType,
		Items:  items,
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

// After the index creation is completed, although the index metadata has already been updated in the key-value store,
// some tables may not have reloaded it yet and therefore cannot access the newly created index.
// As a result, these tables still need to access the new index through the DMLLog.
// To prevent too many completed indexes from being kept in memory, we periodically clean up these finished indexes through cleanupDMLLog.
func cleanupDMLLog() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("DMLLog cleanup goroutine crashed: %v\n%s", err, debug.Stack())
		}
		cleanupDMLLogCloser.Done()
	}()

	timer := time.NewTimer(dmlTaskCleanupTTL)
	for {
		select {
		case <-cleanupDMLLogCloser.HasBeenClosed():
			timer.Stop()
			return
		case <-timer.C:
			var baseMetaList []*BaseMeta

			baseMetaMutex.Lock()
			for _, meta := range baseMetaMgr {
				baseMetaList = append(baseMetaList, meta)
			}
			baseMetaMutex.Unlock()

			for _, meta := range baseMetaList {
				meta.CleanupDMLLog()
			}

			timer.Reset(dmlTaskCleanupTTL)
		}
	}
}
