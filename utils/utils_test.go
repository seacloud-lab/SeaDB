package utils

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	uuid2 "github.com/google/uuid"
	"github.com/stretchr/testify/assert"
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

func TestCreateToken(t *testing.T) {
	now := time.Now()
	uuid, _ := uuid2.NewUUID()
	t.Logf("id: %s", uuid.String())
	exp := now.Add(time.Hour * 24 * 10)
	jwtToken := jwt.NewWithClaims(jwt.GetSigningMethod("HS256"), &Claims{
		Exp:        exp.Unix(),
		UserName:   "admin@seafile.com",
		Permission: "rw",
		DtableUUID: uuid.String(),
	})

	token, _ := jwtToken.SignedString([]byte("M@O8VWUb81YvmtWLHGB2I_V7di5-@0p(MF*GrE!sIws23F"))

	t.Logf("Token %s", token)
}

func TestParseUserId(t *testing.T) {
	userId := GetUserIdFromJwt("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1c2VybmFtZSI6ImFhYSIsInN1YiI6ImRlbW8iLCJpYXQiOjE3MzQ2ODg1NjMsIm5iZiI6MTczNDY4ODU2MywiZXhwIjoxNzM0Nzc0OTYzfQ.EoafQ9H41pR2xD-efKENyB4R-wdeZyDkdojbFukHpBM", "bbb")
	assert.Equal(t, "aaa", userId)
}
