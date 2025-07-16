package worker

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/google/uuid"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	log "github.com/sirupsen/logrus"
)

const (
	FlattenTaskWaiting string = "waiting"
	FlattenTaskRunning string = "running"
	FlattenTaskSuccess string = "success"
	FlattenTaskFailure string = "failure"
)

var (
	flattenWorker = newFlattenWorker()
)

type FlattenWorker struct {
	mutex sync.Mutex
	tasks map[string]FlattenTask
}

type FlattenTask struct {
	ID     string
	BaseID string

	Status    string
	UpdatedAt time.Time
}

func newFlattenWorker() *FlattenWorker {
	var worker FlattenWorker
	worker.tasks = make(map[string]FlattenTask)
	return &worker
}

func GetFlattenTask(baseID, taskID string) (FlattenTask, bool) {
	flattenWorker.mutex.Lock()
	defer flattenWorker.mutex.Unlock()

	if taskID != "" {
		task, ok := flattenWorker.tasks[taskID]
		return task, ok
	}

	var (
		latest FlattenTask
		found  bool
	)
	for _, task := range flattenWorker.tasks {
		if task.BaseID != baseID {
			continue
		}
		if task.UpdatedAt.Before(latest.UpdatedAt) {
			continue
		}
		latest = task
		found = true
	}

	return latest, found
}

func AddFlattenTask(baseID string) (string, error) {
	var task FlattenTask
	task.ID = uuid.New().String()
	task.BaseID = baseID

	err := FlattenWorkerPool.Enqueue(task)
	if err != nil {
		return "", err
	}

	return task.ID, nil
}

func (worker *FlattenWorker) check(obj worker_pool.Task) error {
	newTask, ok := obj.(FlattenTask)
	if !ok {
		return fmt.Errorf("wrong task type for flatten worker %T", obj)
	}

	worker.mutex.Lock()
	defer worker.mutex.Unlock()

	for _, task := range worker.tasks {
		if task.Status == FlattenTaskSuccess || task.Status == FlattenTaskFailure {
			continue
		}
		if task.BaseID == newTask.BaseID {
			return ErrTaskAlreadyRunning
		}
	}

	newTask = newTask.Update(FlattenTaskWaiting)
	flattenWorker.tasks[newTask.ID] = newTask

	return nil
}

func (worker *FlattenWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(FlattenTask)
	if !ok {
		return fmt.Errorf("wrong task type for flatten worker %T", obj)
	}

	worker.mutex.Lock()
	task = task.Update(FlattenTaskRunning)
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	log.Debugf("begin to flatten base %v", task.BaseID)
	err := worker.flatten(task)
	log.Debugf("end to flatten base %v", task.BaseID)

	worker.mutex.Lock()
	if err == nil {
		task = task.Update(FlattenTaskSuccess)
	} else {
		task = task.Update(FlattenTaskFailure)
	}
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	if err != nil {
		return fmt.Errorf("failed to handle flatten task for base %v: %w", task.BaseID, err)
	}

	return nil
}

func (worker *FlattenWorker) flatten(task FlattenTask) error {
	base, err := bm.GetBase(task.BaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s: %w", task.BaseID, err)
	}
	defer base.Close(false)

	err = base.Flatten()
	if err != nil {
		return fmt.Errorf("failed to flatten base: %w", err)
	}

	return nil
}

func (worker *FlattenWorker) gc(closer *z.Closer) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("flatten worker gc crashed: %v\n%s", err, debug.Stack())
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
			if !(task.Status == FlattenTaskSuccess || task.Status == FlattenTaskFailure) {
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

func (task FlattenTask) Update(status string) FlattenTask {
	task.Status = status
	task.UpdatedAt = time.Now()
	return task
}
