package service

import (
	"github.com/seafileltd/sea-db/utils"
)

type (
	TestAppHandler     = appHandler
	TestClaims         = utils.Claims
	TestUpdateRowsBody = UpdateRowsRequest
	TestDeleteRowsBody = DeleteRowsRequest
	TestInsertRowsBody = InsertRowsRequest
	TestQueryBody      = QueryRequest
)
