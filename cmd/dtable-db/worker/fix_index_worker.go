package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	log "github.com/sirupsen/logrus"
)

type FixIndexTask struct {
	BaseID       string
	TableId      string
	TaskId       string
	JustCheck    bool
	RowInfo      *basemanager.FixRowInfo
	Status       FixIndexState
	finishedTime time.Time
}

type FixIndexState string

const (
	FixIndexRunning FixIndexState = "running"
	FixIndexFailed  FixIndexState = "failed"
	FixIndexSuccess FixIndexState = "success"
)

var fixIndexHandler = &FixIndexHandler{
	queue:      map[string]struct{}{},
	fixTaskMap: map[string]*FixIndexTask{},
}

type FixIndexHandler struct {
	queue      map[string]struct{}
	fixTaskMap map[string]*FixIndexTask
	lock       sync.Mutex
}

func (h *FixIndexHandler) check(task worker_pool.Task) error {
	t, ok := task.(*FixIndexTask)
	if !ok {
		return nil
	}

	h.lock.Lock()
	defer h.lock.Unlock()

	if _, ok = h.queue[t.BaseID]; ok {
		return ErrTaskAlreadyRunning
	}
	h.queue[t.BaseID] = struct{}{}
	t.Status = FixIndexRunning
	h.fixTaskMap[t.TaskId] = t
	return nil
}

func (h *FixIndexHandler) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*FixIndexTask)
	if !ok {
		return fmt.Errorf("failed to handle UpdateRowCount: wrong task type (%T)", obj)
	}
	var err error
	h.lock.Lock()
	record := h.fixTaskMap[task.TaskId]
	h.lock.Unlock()

	defer func() {
		done := err == nil
		h.lock.Lock()
		if done {
			record.Status = FixIndexSuccess
		} else {
			record.Status = FixIndexFailed
		}
		delete(h.queue, task.BaseID)
		record.finishedTime = time.Now()
		h.lock.Unlock()
	}()

	var kvBase *basemanager.Base
	kvBase, err = basemanager.GetBase(task.BaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get kv base: %w", err)
	}
	defer kvBase.Close(false)

	var table *basemanager.Table
	table, err = kvBase.GetTableByID(task.TableId, true, nil)
	if err != nil {
		return fmt.Errorf("failed to get kv table %s: %w", task.TableId, err)
	}

	var rowInfo *basemanager.FixRowInfo
	rowInfo, err = basemanager.FixRowsAndIDIndex(ctx, table, task.JustCheck)
	if err != nil {
		return fmt.Errorf("failed to process kv table %s: %w", table.Id, err)
	}
	h.lock.Lock()
	record.RowInfo = rowInfo
	h.lock.Unlock()
	if !task.JustCheck {
		log.Infof("fix index for %s %s success", kvBase.ID, task.TableId)
	}
	return nil
}

func GetFixIndexTaskStatus(baseID, taskID string) (*FixIndexTask, bool) {
	if taskID != "" {
		fixIndexHandler.lock.Lock()
		record, ok := fixIndexHandler.fixTaskMap[taskID]
		fixIndexHandler.lock.Unlock()
		return record, ok
	}
	var (
		latest *FixIndexTask
		found  bool
	)
	for _, task := range fixIndexHandler.fixTaskMap {
		if task.BaseID != baseID {
			continue
		}
		if latest != nil && task.finishedTime.Before(latest.finishedTime) {
			continue
		}
		latest = task
		found = true
	}

	return latest, found
}

func (h *FixIndexHandler) cleanExpiredTasks(closer *z.Closer) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	defer closer.Done()
	for {
		select {
		case <-closer.HasBeenClosed():
			return
		case <-ticker.C:
			h.doClean()
		}
	}
}

func (h *FixIndexHandler) doClean() {
	h.lock.Lock()
	defer h.lock.Unlock()

	for id, t := range h.fixTaskMap {
		if t.Status == FixIndexRunning {
			continue
		}
		if time.Since(t.finishedTime) > time.Minute*5 {
			delete(h.fixTaskMap, id)
		}
	}
}
