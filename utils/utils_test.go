package utils

import (
	"testing"
)

func TestParseTime(tt *testing.T) {
	checkTime(tt, "1999-1-8", 1999, 1, 8, 0, 0, 0)
	checkTime(tt, "1999-01-08", 1999, 1, 8, 0, 0, 0)
	checkTime(tt, "1999-01-08 04:", 1999, 1, 8, 4, 0, 0)
	checkTime(tt, "1999-01-08 04:05", 1999, 1, 8, 4, 5, 0)
	checkTime(tt, "1999-01-08 04:05:06", 1999, 1, 8, 4, 5, 6)
	checkTime(tt, "1999-01-08 04:05:06.007", 1999, 1, 8, 4, 5, 6)
	checkTime(tt, "1999-01-08 4:5:6", 1999, 1, 8, 4, 5, 6)

	checkError(tt, "1999")
	checkError(tt, "1999-")
	checkError(tt, "1999-01")
	checkError(tt, "1999-01-80")
	checkError(tt, "1999-02-29")
}

func checkTime(tt *testing.T, str string, year, month, day, hour, min, sec int) {
	t, err := ParseTime(str)
	if err != nil {
		tt.Fatalf("failed to parse time %q: %v", str, err)
	}

	if t.Year() != year {
		tt.Fatalf("failed to set year %q: %v", str, t.Year())
	}
	if int(t.Month()) != month {
		tt.Fatalf("failed to set month %q: %v", str, t.Month())
	}
	if t.Day() != day {
		tt.Fatalf("failed to set day %q: %v", str, t.Day())
	}
	if t.Hour() != hour {
		tt.Fatalf("failed to set hour %q: %v", str, t.Hour())
	}
	if t.Minute() != min {
		tt.Fatalf("failed to set minute %q: %v", str, t.Minute())
	}
	if t.Second() != sec {
		tt.Fatalf("failed to set second %q: %v", str, t.Second())
	}
}

func checkError(tt *testing.T, str string) {
	_, err := ParseTime(str)
	if err == nil {
		tt.Fatalf("expected to return an error %q", str)
	}
}
