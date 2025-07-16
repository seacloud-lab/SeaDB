package parser

import (
	"time"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

func SqlDateAdd(date sqltypes.Time, years, months, days int) sqltypes.Time {
	newYear, newMonth := date.Year()+years, date.Month()+time.Month(months)
	newDate := sqltypes.NewDateTime(time.Date(newYear, newMonth, 1, date.Hour(), date.Minute(), date.Second(), date.Nanosecond(), date.Location()))

	lastDay := lastDayOfMonth(newDate.Time)

	if date.Day() >= lastDay {
		newDate = newDate.AddDate(0, 0, lastDay-1)
	} else {
		newDate = newDate.AddDate(0, 0, date.Day()-1)
	}

	return newDate.AddDate(0, 0, days)
}

func DateAdd(date time.Time, years, months, days int) time.Time {
	newYear, newMonth := date.Year()+years, date.Month()+time.Month(months)
	newDate := time.Date(newYear, newMonth, 1, date.Hour(), date.Minute(), date.Second(), date.Nanosecond(), date.Location())

	lastDay := lastDayOfMonth(newDate)

	if date.Day() >= lastDay {
		newDate = newDate.AddDate(0, 0, lastDay-1)
	} else {
		newDate = newDate.AddDate(0, 0, date.Day()-1)
	}

	return newDate.AddDate(0, 0, days)
}

func lastDayOfMonth(date time.Time) int {
	return time.Date(date.Year(), date.Month()+1, 0, 0, 0, 0, 0, date.Location()).Day()
}
