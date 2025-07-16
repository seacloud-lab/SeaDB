package worker

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"

	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

const (
	RestoreTaskWaiting string = "waiting"
	RestoreTaskRunning string = "running"
	RestoreTaskSuccess string = "success"
	RestoreTaskFailure string = "failure"
)

var (
	restoreWorker = newRestoreWorker()
)

type RestoreWorker struct {
	mutex sync.Mutex
	tasks map[string]RestoreTask
}

type RestoreTask struct {
	ID             string
	BaseID         string
	NewBaseID      string
	RestoreLatest  bool
	RestoreVersion uint64

	Status    string
	UpdatedAt time.Time
}

func newRestoreWorker() *RestoreWorker {
	worker := new(RestoreWorker)
	worker.tasks = make(map[string]RestoreTask)
	return worker
}

func GetRestoreTask(baseId, taskId string) (*RestoreTask, bool) {
	if taskId != "" {
		restoreWorker.mutex.Lock()
		task, ok := restoreWorker.tasks[taskId]
		restoreWorker.mutex.Unlock()
		return &task, ok
	}
	restoreWorker.mutex.Lock()
	defer restoreWorker.mutex.Unlock()

	var res *RestoreTask
	var found bool
	for _, t := range restoreWorker.tasks {
		t := t
		if t.BaseID == baseId {
			found = true
			if t.Status == RestoreTaskRunning || t.Status == RestoreTaskWaiting {
				return &t, found
			}
			if res == nil {
				res = &t
			} else {
				// There may be multiple finished tasks, and we always return the newest task result.
				if res.UpdatedAt.Before(t.UpdatedAt) {
					res = &t
				}
			}
		}
	}
	return res, found
}

func AddRestoreTask(baseID, newBaseID string, restoreLatest bool, restoreVersion uint64) (string, error) {
	var task RestoreTask
	task.ID = uuid.NewString()
	task.BaseID = baseID
	task.NewBaseID = newBaseID
	task.RestoreLatest = restoreLatest
	task.RestoreVersion = restoreVersion

	err := RestoreWorkerPool.Enqueue(task)
	if err != nil {
		return "", err
	}

	return task.ID, nil
}

func (worker *RestoreWorker) check(obj worker_pool.Task) error {
	newTask, ok := obj.(RestoreTask)
	if !ok {
		return fmt.Errorf("wrong task type for restore worker %T", obj)
	}

	worker.mutex.Lock()
	defer worker.mutex.Unlock()

	for _, task := range worker.tasks {
		if task.Status == RestoreTaskSuccess || task.Status == RestoreTaskFailure {
			continue
		}
		if task.BaseID == newTask.BaseID {
			return ErrTaskAlreadyRunning
		}
	}

	newTask = newTask.Update(RestoreTaskWaiting)
	restoreWorker.tasks[newTask.ID] = newTask

	return nil
}

func (worker *RestoreWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(RestoreTask)
	if !ok {
		return fmt.Errorf("wrong task type for restore worker %T", obj)
	}

	worker.mutex.Lock()
	task = task.Update(RestoreTaskRunning)
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	log.Debugf("begin to restore base %v", task.BaseID)
	err := worker.restore(task)
	log.Debugf("end to restore base %v", task.BaseID)

	worker.mutex.Lock()
	if err == nil {
		task = task.Update(RestoreTaskSuccess)
	} else {
		task = task.Update(RestoreTaskFailure)
	}
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	if err != nil {
		return fmt.Errorf("failed to handle restore task: %w %+v", err, task)
	}

	return nil
}

func (worker *RestoreWorker) restore(task RestoreTask) error {
	err := bm.Restore(task.BaseID, task.RestoreLatest, task.RestoreVersion, task.NewBaseID)
	if err != nil {
		return fmt.Errorf("failed to restore: %w", err)
	}

	base, err := bm.GetBase(task.NewBaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s: %w", task.NewBaseID, err)
	}
	defer base.Close(true)

	tables, err := base.GetTables(nil)
	if err != nil {
		return fmt.Errorf("failed to get tables from base %s: %w", task.NewBaseID, err)
	}
	for _, table := range tables {
		err = metabase.UpdateBaseStats(task.NewBaseID, table.Name)
		if err != nil {
			return fmt.Errorf("failed to update base stats for table %s in base %s: %w", table.Name, task.NewBaseID, err)
		}
	}

	return nil
}

func (worker *RestoreWorker) gc(closer *z.Closer) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("restore gc crashed: %v\n%s", err, debug.Stack())
		}
	}()
	defer closer.Done()

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
		case <-closer.HasBeenClosed():
			return
		}

		now := time.Now()
		worker.mutex.Lock()
		for id, task := range worker.tasks {
			if !(task.Status == RestoreTaskSuccess || task.Status == RestoreTaskFailure) {
				continue
			}
			if now.Sub(task.UpdatedAt) < time.Hour {
				continue
			}
			delete(worker.tasks, id)
		}
		worker.mutex.Unlock()
	}
}

func (task RestoreTask) Update(status string) RestoreTask {
	task.Status = status
	task.UpdatedAt = time.Now()
	return task
}
