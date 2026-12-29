package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/dgraph-io/ristretto/z"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

var (
	deleteColumnOptionWorker = newDeleteColumnOptionWorker()

	DeleteColumnOptionTaskWaiting DeleteColumnOptionTaskStatus = "waiting"
	DeleteColumnOptionTaskRunning DeleteColumnOptionTaskStatus = "running"
	DeleteColumnOptionTaskSuccess DeleteColumnOptionTaskStatus = "success"
	DeleteColumnOptionTaskFailure DeleteColumnOptionTaskStatus = "failure"
)

type DeleteColumnOptionTaskStatus string

// DeleteColumnOptionTask represents a background task that clears deleted
// option values from existing rows and removes the options from metadata.
// The task instance and its option set must be treated as read-only after enqueueing.
type DeleteColumnOptionTask struct {
	ID        string
	BaseID    string
	TableID   string
	ColumnKey string
	OptionIDs map[string]struct{}
	UpdatedAt int64
	Status    DeleteColumnOptionTaskStatus
}

// NewDeleteColumnOptionTask constructs a waiting task for DeleteColumnOptionPool.
// The caller must fix the targets with PrepareDeleteColumnOption and
// must not mutate optionIDs after passing it in. An empty set creates a no-op task.
func NewDeleteColumnOptionTask(baseID, tableID, columnKey string, optionIDs map[string]struct{}) *DeleteColumnOptionTask {
	return &DeleteColumnOptionTask{
		ID:        uuid.NewString(),
		BaseID:    baseID,
		TableID:   tableID,
		ColumnKey: columnKey,
		OptionIDs: optionIDs,
		UpdatedAt: time.Now().Unix(),
		Status:    DeleteColumnOptionTaskWaiting,
	}
}

func (task *DeleteColumnOptionTask) update(status DeleteColumnOptionTaskStatus) *DeleteColumnOptionTask {
	updated := *task
	updated.UpdatedAt = time.Now().Unix()
	updated.Status = status
	return &updated
}

// EnqueueDeleteColumnOptionTask submits task to DeleteColumnOptionPool and
// removes its in-memory record if the pool rejects it (for example when full).
func EnqueueDeleteColumnOptionTask(task *DeleteColumnOptionTask) error {
	err := DeleteColumnOptionPool.Enqueue(task)
	if err != nil {
		deleteColumnOptionWorker.removeTask(task.ID)
		return err
	}
	return nil
}

// GetDeleteColumnOptionTask returns the task matching baseID and taskID, or nil if not found.
// When taskID is empty, it prefers an active task for baseID and otherwise returns the newest finished one.
func GetDeleteColumnOptionTask(baseID, taskID string) *DeleteColumnOptionTask {
	deleteColumnOptionWorker.mutex.Lock()
	defer deleteColumnOptionWorker.mutex.Unlock()

	if taskID != "" {
		task := deleteColumnOptionWorker.tasks[taskID]
		if task == nil || task.BaseID != baseID {
			return nil
		}
		return task
	}

	var res *DeleteColumnOptionTask
	for _, t := range deleteColumnOptionWorker.tasks {
		if t.BaseID != baseID {
			continue
		}
		if t.Status == DeleteColumnOptionTaskWaiting || t.Status == DeleteColumnOptionTaskRunning {
			return t
		}
		if res == nil || res.UpdatedAt < t.UpdatedAt {
			res = t
		}
	}
	return res
}

type DeleteColumnOptionWorker struct {
	mutex sync.Mutex
	tasks map[string]*DeleteColumnOptionTask
}

func newDeleteColumnOptionWorker() *DeleteColumnOptionWorker {
	return &DeleteColumnOptionWorker{
		tasks: make(map[string]*DeleteColumnOptionTask),
	}
}

func (w *DeleteColumnOptionWorker) check(obj worker_pool.Task) error {
	task, ok := obj.(*DeleteColumnOptionTask)
	if !ok {
		return fmt.Errorf("failed to check DeleteColumnOptionTask: wrong task type (%T)", obj)
	}

	w.mutex.Lock()
	w.tasks[task.ID] = task
	w.mutex.Unlock()
	return nil
}

func (w *DeleteColumnOptionWorker) removeTask(taskID string) {
	w.mutex.Lock()
	delete(w.tasks, taskID)
	w.mutex.Unlock()
}

func (w *DeleteColumnOptionWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*DeleteColumnOptionTask)
	if !ok {
		return fmt.Errorf("failed to handle DeleteColumnOptionTask: wrong task type (%T)", obj)
	}

	w.mutex.Lock()
	w.tasks[task.ID] = task.update(DeleteColumnOptionTaskRunning)
	w.mutex.Unlock()

	err := w.run(ctx, task)

	w.mutex.Lock()
	if err != nil {
		w.tasks[task.ID] = task.update(DeleteColumnOptionTaskFailure)
	} else {
		w.tasks[task.ID] = task.update(DeleteColumnOptionTaskSuccess)
	}
	w.mutex.Unlock()

	if err != nil {
		return fmt.Errorf("failed to delete column options on table %s for base %s: %w", task.TableID, task.BaseID, err)
	}

	log.Debugf("success to delete column options on table %s for base %s", task.TableID, task.BaseID)
	return nil
}

func (w *DeleteColumnOptionWorker) run(ctx context.Context, task *DeleteColumnOptionTask) error {
	if len(task.OptionIDs) == 0 {
		return nil
	}

	kvBase, err := bm.GetBase(task.BaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get kv base %s: %w", task.BaseID, err)
	}
	defer kvBase.Close()

	table, err := kvBase.GetTableByID(task.TableID, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s from kv base %s: %w", task.TableID, task.BaseID, err)
	}

	err = table.DeleteColumnOption(ctx, task.ColumnKey, task.OptionIDs)
	if err != nil {
		return err
	}

	if kvBase.IsTemplate() {
		go ScheduleTemplateUpgrade(kvBase.ID)
	}
	return nil
}

// vacuum removes finished delete-column-option tasks older than one hour.
func (w *DeleteColumnOptionWorker) vacuum(closer *z.Closer) {
	defer closer.Done()

	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
		case <-closer.HasBeenClosed():
			return
		}

		now := time.Now()
		w.mutex.Lock()
		for id, task := range w.tasks {
			if task.Status != DeleteColumnOptionTaskSuccess && task.Status != DeleteColumnOptionTaskFailure {
				continue
			}
			if now.Sub(time.Unix(task.UpdatedAt, 0)) < time.Hour {
				continue
			}
			delete(w.tasks, id)
		}
		w.mutex.Unlock()
	}
}
