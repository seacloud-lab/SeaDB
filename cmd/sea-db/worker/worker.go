package worker

import (
	"errors"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
)

var (
	IndexBuilderPool      *worker_pool.WorkerPool
	UpdateRowCountPool    *updateRowCountPool
	UpdateStatisticsPool  *updateStatisticsPool
	RestoreWorkerPool     *worker_pool.WorkerPool
	FixIndexPool          *worker_pool.WorkerPool
	ErrTaskAlreadyRunning = errors.New("task is already running")
)

// Init initializes and starts the background worker to run jobs.
func Init() {
	IndexBuilderPool = worker_pool.NewWorkerPool(3, indexBuilder.Handle, indexBuilder.Check)
	UpdateRowCountPool = newUpdateRowCountPool()
	UpdateStatisticsPool = newUpdateStatisticsPool()
	RestoreWorkerPool = worker_pool.NewWorkerPool(1, restoreWorker.handle, restoreWorker.check)
	FixIndexPool = worker_pool.NewWorkerPool(3, fixIndexHandler.handle, fixIndexHandler.check)

	IndexBuilderPool.AddRunning(1)
	go indexBuilder.vacuum(IndexBuilderPool.Closer)
	RestoreWorkerPool.AddRunning(1)
	go restoreWorker.gc(RestoreWorkerPool.Closer)
	FixIndexPool.Closer.AddRunning(1)
	go fixIndexHandler.cleanExpiredTasks(FixIndexPool.Closer)
}

// Shutdown cancels remaiming tasks in the queue and waits for the workers to
// stop.
func Shutdown() {
	IndexBuilderPool.Shutdown()
	UpdateRowCountPool.Shutdown()
	UpdateStatisticsPool.Shutdown()
	RestoreWorkerPool.Shutdown()
}
