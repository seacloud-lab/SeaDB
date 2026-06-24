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

func TestMatchString(tt *testing.T) {
	testCases := []struct {
		name    string
		pattern string
		input   string
		want    bool
	}{
		{name: "exact match", pattern: "Table1", input: "Table1", want: true},
		{name: "exact mismatch", pattern: "Table1", input: "Table2", want: false},
		{name: "single wildcard", pattern: "*", input: "Table1", want: true},
		{name: "prefix wildcard", pattern: "Table*", input: "Table1", want: true},
		{name: "suffix wildcard", pattern: "*Table", input: "UserTable", want: true},
		{name: "middle wildcard", pattern: "T*1", input: "Table1", want: true},
		{name: "multiple wildcards", pattern: "T*e*1", input: "Table1", want: true},
		{name: "empty wildcard match", pattern: "Table*", input: "Table", want: true},
		{name: "wildcard no match short suffix", pattern: "Table*1", input: "Table", want: false},
		{name: "wildcard no match trailing digits", pattern: "Table*1", input: "Table123", want: false},
		{name: "empty string exact", pattern: "", input: "", want: true},
		{name: "empty string wildcard", pattern: "*", input: "", want: true},
		{name: "wildcard matches middle segment", pattern: "Table*Name", input: "TableUserName", want: true},
		{name: "wildcard matches suffix segment", pattern: "*Table", input: "UserTable", want: true},
		{name: "wildcard matches trailing segment", pattern: "Table*", input: "TableUser", want: true},
		{name: "multiple wildcards with suffix", pattern: "Table*Name*2026", input: "TableUserNameProd2026", want: true},
		{name: "multiple wildcards suffix mismatch", pattern: "Table*Name*2026", input: "TableUserNameProd2025", want: false},
		{name: "wildcard retries after partial suffix mismatch", pattern: "Table*Name", input: "TableNaXName", want: true},
		{name: "wildcard backtracks before suffix", pattern: "Table*Name", input: "TableUserProdName", want: true},
		{name: "unicode exact match", pattern: "表1", input: "表1", want: true},
		{name: "unicode wildcard match", pattern: "表*名", input: "表用户名", want: true},
		{name: "unicode wildcard mismatch", pattern: "表*名", input: "表用户", want: false},
	}

	for _, tc := range testCases {
		tt.Run(tc.name, func(tt *testing.T) {
			got := matchString(tc.pattern, tc.input)
			if got != tc.want {
				tt.Fatalf("matchString(%q, %q) = %v, want %v", tc.pattern, tc.input, got, tc.want)
			}
		})
	}
}
