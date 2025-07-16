package parser

import (
	"testing"
	"time"
)

func TestDateAdd(t *testing.T) {
	tests := []struct {
		name     string
		date     time.Time
		years    int
		months   int
		days     int
		expected time.Time
	}{
		{
			name:     "Add 1 month to January 31, 2024",
			date:     time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC),
			years:    0,
			months:   1,
			days:     0,
			expected: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "Subtract 1 month from March 31, 2024",
			date:     time.Date(2024, 3, 31, 0, 0, 0, 0, time.UTC),
			years:    0,
			months:   -1,
			days:     0,
			expected: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "Add 1 year to February 29, 2024",
			date:     time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
			years:    1,
			months:   0,
			days:     0,
			expected: time.Date(2025, 2, 28, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "Add 1 month to October 31, 2024",
			date:     time.Date(2024, 10, 31, 0, 0, 0, 0, time.UTC),
			years:    0,
			months:   1,
			days:     0,
			expected: time.Date(2024, 11, 30, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "Add 10 days to December 31, 2024",
			date:     time.Date(2024, 12, 31, 0, 0, 0, 0, time.UTC),
			years:    0,
			months:   0,
			days:     10,
			expected: time.Date(2025, 1, 10, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := DateAdd(tt.date, tt.years, tt.months, tt.days)
			if !result.Equal(tt.expected) {
				t.Errorf("got %v, want %v", result, tt.expected)
			}
		})
	}
}
