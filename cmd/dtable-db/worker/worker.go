package worker

import (
	"errors"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
)

var (
	IndexBuilderPool      *worker_pool.WorkerPool
	UpdateRowCountPool    *updateRowCountPool
	RestoreWorkerPool     *worker_pool.WorkerPool
	FlattenWorkerPool     *worker_pool.WorkerPool
	VLogGCWorkerPool      *worker_pool.WorkerPool
	FixIndexPool          *worker_pool.WorkerPool
	ErrTaskAlreadyRunning = errors.New("task is already running")
)

// Init initializes and starts the background worker to run jobs.
func Init() {
	IndexBuilderPool = worker_pool.NewWorkerPool(3, indexBuilder.Handle, indexBuilder.Check)
	UpdateRowCountPool = newUpdateRowCountPool()
	RestoreWorkerPool = worker_pool.NewWorkerPool(1, restoreWorker.handle, restoreWorker.check)
	FlattenWorkerPool = worker_pool.NewWorkerPool(1, flattenWorker.handle, flattenWorker.check)
	VLogGCWorkerPool = worker_pool.NewWorkerPool(1, vlogGCWorker.handle, vlogGCWorker.check)
	FixIndexPool = worker_pool.NewWorkerPool(3, fixIndexHandler.handle, fixIndexHandler.check)

	IndexBuilderPool.AddRunning(1)
	go indexBuilder.vacuum(IndexBuilderPool.Closer)
	RestoreWorkerPool.AddRunning(1)
	go restoreWorker.gc(RestoreWorkerPool.Closer)
	FlattenWorkerPool.AddRunning(1)
	go flattenWorker.gc(FlattenWorkerPool.Closer)
	VLogGCWorkerPool.AddRunning(1)
	go vlogGCWorker.gc(VLogGCWorkerPool.Closer)
	FixIndexPool.Closer.AddRunning(1)
	go fixIndexHandler.cleanExpiredTasks(FixIndexPool.Closer)
}

// Shutdown cancels remaiming tasks in the queue and waits for the workers to
// stop.
func Shutdown() {
	IndexBuilderPool.Shutdown()
	UpdateRowCountPool.Shutdown()
	RestoreWorkerPool.Shutdown()
	FlattenWorkerPool.Shutdown()
	VLogGCWorkerPool.Shutdown()
}
