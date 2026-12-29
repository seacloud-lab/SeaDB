package worker

import (
	"errors"

	"github.com/seafileltd/sea-db/cmd/common/worker_pool"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
)

var (
	IndexBuilderPool       *worker_pool.WorkerPool
	DeleteColumnOptionPool *worker_pool.WorkerPool
	UpdateRowCountPool     *updateRowCountPool
	UpdateStatisticsPool   *updateStatisticsPool
	RestoreWorkerPool      *worker_pool.WorkerPool
	TemplateUpgradePool    *worker_pool.WorkerPool
	ImportWorkerPool       *worker_pool.WorkerPool
	ExportWorkerPool       *worker_pool.WorkerPool
	PebbleBackupWorker     *pebbleBackupWorker
	ErrTaskAlreadyRunning  = errors.New("task is already running")
)

// Init initializes and starts the background worker to run jobs.
func Init() {
	IndexBuilderPool = worker_pool.NewWorkerPool(3, indexBuilder.Handle, indexBuilder.Check)
	DeleteColumnOptionPool = worker_pool.NewWorkerPool(3, deleteColumnOptionWorker.handle, deleteColumnOptionWorker.check)
	UpdateRowCountPool = newUpdateRowCountPool()
	UpdateStatisticsPool = newUpdateStatisticsPool()
	RestoreWorkerPool = worker_pool.NewWorkerPool(1, restoreWorker.handle, restoreWorker.check)
	TemplateUpgradePool = worker_pool.NewWorkerPool(3, templateUpgradeWorker.handle, templateUpgradeWorker.check)
	ImportWorkerPool = worker_pool.NewWorkerPool(3, importExportWorker.handle, nil)
	ExportWorkerPool = worker_pool.NewWorkerPool(3, importExportWorker.handle, nil)
	if option.PebbleBackup.Enable {
		PebbleBackupWorker = newPebbleBackupWorker(option.PebbleBackup.BackupAt)
		go PebbleBackupWorker.run()
	}

	IndexBuilderPool.AddRunning(1)
	go indexBuilder.vacuum(IndexBuilderPool.Closer)
	DeleteColumnOptionPool.AddRunning(1)
	go deleteColumnOptionWorker.vacuum(DeleteColumnOptionPool.Closer)
	RestoreWorkerPool.AddRunning(1)
	go restoreWorker.gc(RestoreWorkerPool.Closer)

	StartTemplateUpgradeRecovery()
	startAutomationWorker()
}

// Shutdown cancels remaiming tasks in the queue and waits for the workers to
// stop.
func Shutdown() {
	stopAutomationWorker()
	IndexBuilderPool.Shutdown()
	DeleteColumnOptionPool.Shutdown()
	UpdateRowCountPool.Shutdown()
	UpdateStatisticsPool.Shutdown()
	RestoreWorkerPool.Shutdown()
	TemplateUpgradePool.Shutdown()
	ImportWorkerPool.Shutdown()
	ExportWorkerPool.Shutdown()
	if PebbleBackupWorker != nil {
		PebbleBackupWorker.Shutdown()
		PebbleBackupWorker = nil
	}
	StopTemplateUpgradeRecovery()
}
