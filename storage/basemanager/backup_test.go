package basemanager

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
)

var testBackups map[int]Backup

const testBaseId = "0ad325b9-e71a-43a1-8208-e2f49d500bb1"

var now = time.Date(2024, 6, 12, 0, 0, 0, 0, time.Local)

func createMockStorageServer() *httptest.Server {
	h := mux.NewRouter()
	h.Methods("DELETE").Path("/backups/0ad325b9-e71a-43a1-8208-e2f49d500bb1/{version}").
		HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			v := mux.Vars(r)["version"]
			version, _ := strconv.ParseInt(v, 10, 64)
			delete(testBackups, int(version))
		})
	h.Methods("GET").Path("/backups/0ad325b9-e71a-43a1-8208-e2f49d500bb1").
		HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			res := make([]Backup, 0, len(testBackups))
			for _, b := range testBackups {
				res = append(res, b)
			}
			b, _ := json.Marshal(res)
			_, _ = writer.Write(b)
		})

	ts := httptest.NewServer(h)
	return ts
}

func TestCleanBackup(t *testing.T) {
	testBackups = map[int]Backup{
		1: {
			// remove
			Version: 1,
			CTime:   time.Date(2024, 1, 1, 0, 0, 0, 0, time.Local).Unix(),
		},
		2: {
			Version: 2,
			CTime:   time.Date(2024, 1, 2, 0, 0, 0, 0, time.Local).Unix(),
		},
		3: {
			// keep
			Version: 3,
			CTime:   time.Date(2024, 2, 12, 0, 0, 0, 0, time.Local).Unix(),
		},
		4: {
			// 92 days, keep, there isn't other outdated backup in the same month.
			Version: 4,
			CTime:   time.Date(2024, 3, 12, 0, 0, 0, 0, time.Local).Unix(),
		},
		5: {
			// 89 days, keep
			Version: 5,
			CTime:   time.Date(2024, 3, 15, 0, 0, 0, 0, time.Local).Unix(),
		},
		6: {
			// lower than 90, keep
			Version: 6,
			CTime:   time.Date(2024, 3, 16, 0, 0, 0, 0, time.Local).Unix(),
		},
		100: {
			// remove
			Version: 100,
			CTime:   time.Date(2023, 6, 1, 0, 0, 0, 0, time.Local).Unix(),
		},
		101: {
			// remove
			Version: 101,
			CTime:   time.Date(2023, 6, 2, 0, 0, 0, 0, time.Local).Unix(),
		},
	}
	ts := createMockStorageServer()
	option.InitDefaultOptions()
	assert.EqualValues(t, 0, option.Backup.KeepDays)
	assert.EqualValues(t, 0, option.Backup.KeepFrequencyDays)
	assert.EqualValues(t, 0, option.Backup.NumOfBackup)
	option.Backup.DtableStorageServerUrl = ts.URL
	option.Backup.KeepDays = 360
	option.Backup.KeepFrequencyDays = 90

	err := cleanupBackupsWithTime(testBaseId, now)
	assert.Nil(t, err)
	assert.EqualValues(t, 5, len(testBackups))
	assert.Contains(t, testBackups, 2)
	assert.Contains(t, testBackups, 3)
	assert.Contains(t, testBackups, 4)
	assert.Contains(t, testBackups, 5)
	assert.Contains(t, testBackups, 6)

	assert.NotContains(t, testBackups, 1)
	assert.NotContains(t, testBackups, 100)
	assert.NotContains(t, testBackups, 101)

	testBackups = map[int]Backup{
		5: {
			// 89 days, keep
			Version: 5,
			CTime:   time.Date(2024, 3, 15, 0, 0, 0, 0, time.Local).Unix(),
		},
		6: {
			// lower than 90, keep
			Version: 6,
			CTime:   time.Date(2024, 3, 16, 0, 0, 0, 0, time.Local).Unix(),
		},
	}
	err = cleanupBackupsWithTime(testBaseId, now)
	assert.Nil(t, err)
	assert.Contains(t, testBackups, 5)
	assert.Contains(t, testBackups, 6)
	assert.EqualValues(t, 2, len(testBackups))
}
