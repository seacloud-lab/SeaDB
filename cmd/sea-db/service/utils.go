package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/storage/basemanager"
)

func getTableByIdOrName(base *basemanager.Base, tableId, tableName string, skipCache bool) (*basemanager.Table, *appError) {
	if tableId == "" && tableName == "" {
		return nil, &appError{
			Message: "require table_id or table_name",
			Code:    http.StatusBadRequest,
		}
	}
	if tableId != "" {
		table, err := base.GetTableByID(tableId, skipCache, nil)
		if err == nil {
			return table, nil
		}
		if !errors.Is(err, basemanager.ErrTableNotExist) {
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}
	if tableName != "" {
		table, err := base.GetTableByName(tableName, skipCache, nil)
		if err == nil {
			return table, nil
		}
		if !errors.Is(err, basemanager.ErrTableNotExist) {
			return nil, &appError{
				Error:   err,
				Message: "internal server error",
				Code:    http.StatusInternalServerError,
			}
		}
	}
	return nil, &appError{
		Message: fmt.Sprintf("table name [%s] or id [%s] not exists in KV base %s", tableName, tableId, base.ID),
		Code:    http.StatusNotFound,
	}
}

func syncTemplateVersionAndScheduleUpgrade(ctx context.Context, base *basemanager.Base) {
	if !base.IsTemplate() {
		return
	}

	go worker.ScheduleTemplateUpgrade(base.ID)
}
