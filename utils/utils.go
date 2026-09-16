package utils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/docker/go-units"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gopkg.in/ini.v1"
)

var MetabaseUUID = "f5a24a4e-a5bf-463a-b878-13b0a3a509c8"
var DefaultTemplateBaseUUID = "F430619F-DB79-4D13-B5CD-15A3E04F068E"

// ParseTime convert timeStr into time struct.
// The time string should be in "2020-08-09 12:00:01" format or "2019-10-12T07:20:50.52Z" format.
// We first parse the time as RFC3339Nano, and if there is an error, parse it according to the following logic.
// If hour, minute, or second are omitted from the input string, they're assumed to be zero.
// E.g. "2020-08-09 12" is converted to the time equals to "2020-08-09 12:00:00".
// However, the yyyy-mm-dd part should be complete.
// The returned time struct is in local time zone.
func ParseTime(timeStr string) (time.Time, error) {
	if len(timeStr) == 0 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	var err error
	// Add parsing time in RFC3339Nano format.
	t, err := time.Parse(time.RFC3339Nano, timeStr)
	if err == nil {
		return t.Local(), nil
	}

	var i, j int = 0, 1
	var year, month, day, hour, min, sec int

	for ; j < len(timeStr) && timeStr[j] != '-' && timeStr[j] != '.'; j++ {
	}
	if year, err = strconv.Atoi(timeStr[i:j]); err != nil {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	j = minimal(j+1, len(timeStr))
	for i = j; j < len(timeStr) && timeStr[j] != '-' && timeStr[j] != '.'; j++ {
	}
	if month, err = strconv.Atoi(timeStr[i:j]); err != nil || month < 1 || month > 12 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	j = minimal(j+1, len(timeStr))
	for i = j; j < len(timeStr) && timeStr[j] != ' '; j++ {
	}
	if day, err = strconv.Atoi(timeStr[i:j]); err != nil || day < 1 || day > 31 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	j = minimal(j+1, len(timeStr))
	for i = j; j < len(timeStr) && timeStr[j] != ':'; j++ {
	}
	if i == j {
		return timeAt(timeStr, year, month, day, hour, min, sec)
	}
	if hour, err = strconv.Atoi(timeStr[i:j]); err != nil || hour < 0 || hour > 24 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	j = minimal(j+1, len(timeStr))
	for i = j; j < len(timeStr) && timeStr[j] != ':'; j++ {
	}
	if i == j {
		return timeAt(timeStr, year, month, day, hour, min, sec)
	}
	if min, err = strconv.Atoi(timeStr[i:j]); err != nil || min < 0 || min > 60 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	j = minimal(j+1, len(timeStr))
	for i = j; j < len(timeStr) && timeStr[j] != ' ' && timeStr[j] != '.'; j++ {
	}
	if i == j {
		return timeAt(timeStr, year, month, day, hour, min, sec)
	}
	if sec, err = strconv.Atoi(timeStr[i:j]); err != nil || sec < 0 || sec > 60 {
		return time.Time{}, fmt.Errorf("invalid time string: %q", timeStr)
	}

	return timeAt(timeStr, year, month, day, hour, min, sec)
}

func timeAt(str string, year, month, day, hour, min, sec int) (time.Time, error) {
	t := time.Date(year, time.Month(month), day, hour, min, sec, 0, time.Local)
	if t.Year() != year || int(t.Month()) != month || t.Day() != day ||
		t.Hour() != hour || t.Minute() != min || t.Second() != sec {
		return time.Time{}, fmt.Errorf("invalid time string: %q", str)
	}
	return t, nil
}

func minimal(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// GoID returns the current goroutine id
func GoID() int {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	fields := strings.Fields(strings.TrimPrefix(string(buf[:n]), "goroutine "))
	if len(fields) == 0 {
		return 0
	}
	id, _ := strconv.Atoi(fields[0])
	return id
}

func CalculateNextTriggerDuration(trigger time.Time) time.Duration {
	now := time.Now().Local()

	trigger = time.Date(now.Year(), now.Month(), now.Day(), trigger.Hour(), trigger.Minute(), 0, 0, now.Location())

	// if after time add 24 hour.
	if now.After(trigger) {
		trigger = trigger.Add(24 * time.Hour)
	}
	delay := trigger.Sub(now)
	return delay
}

func DecimalRound(x float64, digit int32) float64 {
	vDecimal := decimal.NewFromFloat(x)
	resultFloat, _ := vDecimal.Round(digit).Float64()
	return resultFloat
}

// ParseHumanDuration
// It parses the duration and supports plain numbers as well as human-friendly formats.
// Returns the value corresponding to defaultUnit.
// For human-friendly formats, valid time units are "ns", "us" (or "µs"), "ms", "s", "m", "h"
func ParseHumanDuration(key string, defaultUnit time.Duration) (int, error) {
	if val, err := strconv.ParseInt(key, 10, 64); err == nil {
		return int(val), nil
	}
	d, err := time.ParseDuration(key)
	if err != nil {
		return 0, err
	}
	return int(d / defaultUnit), nil
}

// ParseHumanSize
// It parses the storage size and supports plain numbers as well as human-friendly formats.
// Returns the value corresponding to defaultUnit.
// It is parsed in binary, e.g., MB or M is treated as MiB.
// For human-friendly formats, valid units are "KiB", "MiB", "GiB", "TiB", "PiB"
func ParseHumanSize(key *ini.Key, defaultUnit int) (int, error) {
	if val, err := key.Int(); err == nil {
		return val, nil
	}
	Bytes, err := units.RAMInBytes(key.String())
	if err != nil {
		return 0, err
	}
	return int(Bytes) / defaultUnit, nil
}

// SleepCtx sleeps for the specified duration or until the context is canceled.
func SleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Canceled
	}
}

func UUIDTo32Chars(uuid string) string {
	if len(uuid) == 36 {
		return strings.ReplaceAll(uuid, "-", "")
	} else {
		return uuid
	}
}

func SerializeObject(w io.Writer, obj any) error {
	encoder := json.NewEncoder(w)
	return encoder.Encode(obj)
}

const possible = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789abcdefghijklmnopqrstuvwxyz0123456789"

func GeneratorViewId(views []map[string]interface{}) string {
	mp := make(map[string]struct{})
	for _, v := range views {
		id, _ := v["_id"].(string)
		mp[id] = struct{}{}
	}
	return genIds(mp, 4)
}

func Generator4LengthId(ids []string) string {
	mp := make(map[string]struct{})
	for _, v := range ids {
		mp[v] = struct{}{}
	}

	return genIds(mp, 4)
}

func Generator4LengthIdWithMap[T any](ids map[string]T) string {
	return genIds(ids, 4)
}

func genIds[T any](mp map[string]T, length int) string {
	var res string
	for {
		key := make([]byte, length)
		for i := range length {
			key[i] = possible[int(math.Floor(rand.Float64()*float64(len(possible))))]
		}
		if _, ok := mp[string(key)]; !ok {
			res = string(key)
			break
		}
	}
	return res
}

// ValidateBaseName validates that a base name is non-empty, conforms to the allowed character
// whitelist (letters, digits, underscores, hyphens, dots, and spaces), does not start with a hyphen or space,
// does not end with a space, is not a reserved name "template", and is not formatted as a UUID.
func ValidateBaseName(name string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("base name is required")
	}
	if name == "template" {
		return errors.New("template is a reserved name")
	}
	if name == "." || name == ".." {
		return errors.New("base name cannot be dot or dot dot")
	}
	if uuid.Validate(name) == nil {
		return errors.New("base name cannot be a uuid")
	}

	runes := []rune(name)
	if len(runes) > 128 {
		return errors.New("base name cannot exceed 128 characters")
	}

	first := runes[0]
	if !unicode.IsLetter(first) && !unicode.IsDigit(first) && first != '_' && first != '.' {
		return fmt.Errorf("invalid base name %q: must start with a letter, digit, dot, or underscore", name)
	}

	if runes[len(runes)-1] == ' ' {
		return fmt.Errorf("invalid base name %q: cannot end with a space", name)
	}

	for _, r := range runes {
		if !isAllowedBaseNameRune(r) {
			return fmt.Errorf("invalid character %q in base name: only letters, digits, '_', '-', '.', and spaces are allowed", r)
		}
	}
	return nil
}

func isAllowedBaseNameRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '.' || r == ' '
}
