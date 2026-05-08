package sqltypes

import (
	"time"

	"github.com/bytedance/sonic"
)

// Time
// is a formated wrapper of time.Time.
// only used in formula calculation.
type Time struct {
	FormatStr string
	time.Time
}

func (s Time) MarshalJSON() ([]byte, error) {
	return sonic.Marshal(s.Time)
}

func (s Time) ConvertISOStandard() string {
	formatStr := ""
	switch s.FormatStr {
	case "YYYY-MM-DD HH:mm":
		formatStr = "2006-01-02 15:04"
	case "YYYY-MM-DD":
		formatStr = "2006-01-02"
	case "M/D/YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "M/D/YYYY":
		formatStr = "2006-01-02"
	case "DD/MM/YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "DD/MM/YYYY":
		formatStr = "2006-01-02"
	case "DD.MM.YYYY HH:mm":
		formatStr = "2006-01-02 15:04"
	case "DD.MM.YYYY":
		formatStr = "2006-01-02"
	default:
		formatStr = "2006-01-02"
	}
	return s.Time.Format(formatStr)
}

func (s Time) ConvertString() string {
	formatStr := ""
	switch s.FormatStr {
	case "YYYY-MM-DD HH:mm":
		formatStr = "2006-01-02 15:04"
	case "YYYY-MM-DD":
		formatStr = "2006-01-02"
	case "M/D/YYYY HH:mm":
		formatStr = "1/2/2006 15:04"
	case "M/D/YYYY":
		formatStr = "1/2/2006"
	case "DD/MM/YYYY HH:mm":
		formatStr = "02/01/2006 15:04"
	case "DD/MM/YYYY":
		formatStr = "02/01/2006"
	case "DD.MM.YYYY HH:mm":
		formatStr = "02.01.2006 15:04"
	case "DD.MM.YYYY":
		formatStr = "02.01.2006"
	default:
		formatStr = "2006-01-02"
	}
	return s.Time.Format(formatStr)
}

func (s Time) AddDate(years int, months int, days int) Time {
	return Time{
		FormatStr: s.FormatStr,
		Time:      s.Time.AddDate(years, months, days),
	}
}

func (s Time) Add(d time.Duration) Time {
	return Time{FormatStr: s.FormatStr, Time: s.Time.Add(d)}
}

func (s Time) Sub(u Time) time.Duration {
	return s.Time.Sub(u.Time)
}

// NewDate
// generate a sqltypes.Time with default format without minute
func NewDate(v time.Time) Time {
	return Time{Time: v, FormatStr: ""}
}

// NewDateTime
// generate a sqltypes.Time with default format with minute
func NewDateTime(v time.Time) Time {
	return Time{Time: v, FormatStr: "YYYY-MM-DD HH:mm"}
}

// GetRealTime
// check the input value is time.Time or sqltypes.Time, if true, return the time.Time value,
// otherwise, return a empty time.Time value.
func GetRealTime(v interface{}) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		{
			return x, true
		}
	case Time:
		{
			return x.Time, true
		}
	}
	return time.Time{}, false
}

// GetSqltypesTime
// check the input value is time.Time or sqltypes.Time, if true, return the sqltypes.Time value,
// otherwise, return a empty time.Time value.
func GetSqltypesTime(v interface{}) (Time, bool) {
	switch x := v.(type) {
	case time.Time:
		{
			return NewDateTime(x), true
		}
	case Time:
		{
			return x, true
		}
	}
	return Time{}, false
}
