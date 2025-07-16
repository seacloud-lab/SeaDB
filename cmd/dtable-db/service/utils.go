package service

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/seafileltd/dtable-db/storage/basemanager"
)

func getTableByIdOrName(base *basemanager.Base, tableId, tableName string) (*basemanager.Table, *appError) {
	if tableId == "" && tableName == "" {
		return nil, &appError{
			Message: "require table_id or table_name",
			Code:    http.StatusBadRequest,
		}
	}
	if tableId != "" {
		table, err := base.GetTableByID(tableId, false, nil)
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
		table, err := base.GetTableByName(tableName, false, nil)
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
