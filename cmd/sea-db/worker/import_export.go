package worker

import (
	"context"
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	"github.com/seafileltd/sea-db/utils"
)

var (
	importExportWorker = newImportExportWorker()
)

type ImportExportWorker struct{}

func newImportExportWorker() *ImportExportWorker {
	return &ImportExportWorker{}
}

type ImportExportTask struct {
	Run   func(ctx context.Context) *utils.AppError
	Error chan *utils.AppError
}

func (w *ImportExportWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*ImportExportTask)
	if !ok {
		return fmt.Errorf("wrong task type for import and import worker %T", obj)
	}

	appErr := task.Run(ctx)
	task.Error <- appErr
	return nil
}

func EnqueueImportTask(task *ImportExportTask) error {
	return ImportWorkerPool.Enqueue(task)
}

func EnqueueExportTask(task *ImportExportTask) error {
	return ExportWorkerPool.Enqueue(task)
}
