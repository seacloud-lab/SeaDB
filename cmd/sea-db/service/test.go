package service

import (
	"github.com/seafileltd/sea-db/utils"
)

type TestAppHandler = appHandler
type TestClaims = utils.Claims

type (
	TestInsertRowsBody = InsertRowsRequest
	TestQueryBody      = QueryRequest
)
