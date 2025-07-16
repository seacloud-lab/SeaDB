package service

import (
	"github.com/seafileltd/dtable-db/utils"
)

type TestAppHandler = appHandler
type TestClaims = utils.Claims

type (
	TestInsertRowsBody = InsertRowsRequest
	TestQueryBody      = QueryRequest
)
