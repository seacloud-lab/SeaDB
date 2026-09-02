package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
)

var (
	importExportWorker = newImportExportWorker()
)

type ImportExportWorker struct{}

func newImportExportWorker() *ImportExportWorker {
	return &ImportExportWorker{}
}

type ImportExportTask struct {
	Ctx   context.Context
	Run   func(ctx context.Context) error
	Error chan error
}

func (w *ImportExportWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*ImportExportTask)
	if !ok {
		return fmt.Errorf("wrong task type for import and import worker %T", obj)
	}

	if err := task.Ctx.Err(); err != nil {
		task.Error <- err
		return nil
	}

	err := task.Run(ctx)
	task.Error <- err
	return err
}

func EnqueueImportExportTask(task *ImportExportTask) error {
	return ImportWorkerPool.Enqueue(task)
}
