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
	VLogGCTaskWaiting string = "waiting"
	VLogGCTaskRunning string = "running"
	VLogGCTaskSuccess string = "success"
	VLogGCTaskFailure string = "failure"
)

var (
	vlogGCWorker = newVLogGCWorker()
)

type VLogGCWorker struct {
	mutex sync.Mutex
	tasks map[string]VLogGCTask
}

type VLogGCTask struct {
	ID     string
	BaseID string

	Status    string
	UpdatedAt time.Time
}

func newVLogGCWorker() *VLogGCWorker {
	var worker VLogGCWorker
	worker.tasks = make(map[string]VLogGCTask)
	return &worker
}

func GetVLogGCTask(baseID, taskID string) (VLogGCTask, bool) {
	vlogGCWorker.mutex.Lock()
	defer vlogGCWorker.mutex.Unlock()

	if taskID != "" {
		task, ok := vlogGCWorker.tasks[taskID]
		return task, ok
	}

	var (
		latest VLogGCTask
		found  bool
	)
	for _, task := range vlogGCWorker.tasks {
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

func AddVLogGCTask(baseID string) (string, error) {
	var task VLogGCTask
	task.ID = uuid.New().String()
	task.BaseID = baseID

	err := VLogGCWorkerPool.Enqueue(task)
	if err != nil {
		return "", err
	}

	return task.ID, nil
}

func (worker *VLogGCWorker) check(obj worker_pool.Task) error {
	newTask, ok := obj.(VLogGCTask)
	if !ok {
		return fmt.Errorf("wrong task type for vlog gc worker %T", obj)
	}

	worker.mutex.Lock()
	defer worker.mutex.Unlock()

	for _, task := range worker.tasks {
		if task.Status == VLogGCTaskSuccess || task.Status == VLogGCTaskFailure {
			continue
		}
		if task.BaseID == newTask.BaseID {
			return ErrTaskAlreadyRunning
		}
	}

	newTask = newTask.Update(VLogGCTaskWaiting)
	vlogGCWorker.tasks[newTask.ID] = newTask

	return nil
}

func (worker *VLogGCWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(VLogGCTask)
	if !ok {
		return fmt.Errorf("wrong task type for vlog gc worker %T", obj)
	}

	worker.mutex.Lock()
	task = task.Update(VLogGCTaskRunning)
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	log.Debugf("begin to run vlog gc %v", task.BaseID)
	err := worker.runVLogGC(task)
	log.Debugf("end to run vlog gc %v", task.BaseID)

	worker.mutex.Lock()
	if err == nil {
		task = task.Update(VLogGCTaskSuccess)
	} else {
		task = task.Update(VLogGCTaskFailure)
	}
	worker.tasks[task.ID] = task
	worker.mutex.Unlock()

	if err != nil {
		return fmt.Errorf("failed to handle vlog gc task for base %v: %w", task.BaseID, err)
	}

	return nil
}

func (worker *VLogGCWorker) runVLogGC(task VLogGCTask) error {
	base, err := bm.GetBase(task.BaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s: %w", task.BaseID, err)
	}
	defer base.Close(false)

	err = base.RunVLogGC()
	if err != nil {
		return fmt.Errorf("failed to vlogGC base: %w", err)
	}

	// VLogGC relocates live entries into new vlog files and updates their keys
	// to reference those new files. The original keys still point to the old
	// (now-missing) vlog files, which triggers error messages in BadgerDB.
	// Running Flatten after VLogGC resolves this issue.
	err = base.Flatten()
	if err != nil {
		return fmt.Errorf("failed to run flatten: %w", err)
	}

	return nil
}

func (worker *VLogGCWorker) gc(closer *z.Closer) {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("vlog gc worker gc crashed: %v\n%s", err, debug.Stack())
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
			if !(task.Status == VLogGCTaskSuccess || task.Status == VLogGCTaskFailure) {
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

func (task VLogGCTask) Update(status string) VLogGCTask {
	task.Status = status
	task.UpdatedAt = time.Now()
	return task
}
