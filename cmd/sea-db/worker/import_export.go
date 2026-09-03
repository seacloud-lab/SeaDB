package worker

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	"github.com/seafileltd/sea-db/utils"
	log "github.com/sirupsen/logrus"
)

var (
	importExportWorker = newImportExportWorker()
)

type ImportExportWorker struct{}

func newImportExportWorker() *ImportExportWorker {
	return &ImportExportWorker{}
}

type ImportExportTask struct {
	Run   func() *utils.AppError
	Error chan *utils.AppError
}

func (w *ImportExportWorker) handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*ImportExportTask)
	if !ok {
		return fmt.Errorf("wrong task type for import and import worker %T", obj)
	}

	var appErr *utils.AppError

	defer func() {
		if err := recover(); err != nil {
			log.Errorf("import or export task failed: %v\n%s", err, debug.Stack())
			// Report the recovered panic so the waiting HTTP handler can return a 500.
			appErr = &utils.AppError{
				Error:   fmt.Errorf("task panic: %v", err),
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
		task.Error <- appErr
	}()

	appErr = task.Run()
	return nil
}

func EnqueueImportTask(task *ImportExportTask) error {
	return ImportWorkerPool.Enqueue(task)
}

func EnqueueExportTask(task *ImportExportTask) error {
	return ExportWorkerPool.Enqueue(task)
}
