package basemanager

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sort"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/DataDog/zstd"
	"github.com/dgraph-io/badger/v3"
	log "github.com/sirupsen/logrus"
)

// Backup generates backups of DB.
// If version is not zero, an incremental backup will be generated.
func (base *Base) Backup(w io.Writer, version uint64) (uint64, error) {
	version, err := base.db.Backup(w, version)
	if err != nil {
		err := fmt.Errorf("failed to backup base %s: %v", base.ID, err)
		return 0, err
	}
	return version, nil
}

// Load restores DB from backups.
func Load(r io.Reader, uuid string, firstPartition bool) error {
	dir := path.Join(option.Storage.DataDir, uuid)
	_, err := os.Stat(dir)
	if firstPartition && !os.IsNotExist(err) {
		err := fmt.Errorf("cannot restore an existing base %s", uuid)
		return err
	}

	opts := badger.DefaultOptions(dir)
	opts = opts.WithLoggingLevel(badger.ERROR)
	db, err := badger.Open(opts)
	if err != nil {
		err := fmt.Errorf("failed to open database for restore %s: %v", uuid, err)
		return err
	}
	defer db.Close()

	err = db.Load(r, 16)
	if err != nil {
		err := fmt.Errorf("failed to restore base %s: %v", uuid, err)
		return err
	}

	return nil
}

// Restore will create a new base from specified backup.
// baseID is the base to be restored.
// restoreLatest indicates whether to restore the latest backup.
// version is the version to be restored if restoreLatest is false.
// newBaseID specifies the base ID of the new base.
func Restore(baseID string, restoreLatest bool, restoreVersion uint64, newBaseID string) error {
	backups, err := listBackups(baseID)
	if err != nil {
		return fmt.Errorf("failed to list backups: %w", err)
	} else if len(backups) == 0 {
		return fmt.Errorf("no backups found")
	}

	var version uint64
	if restoreLatest {
		backup := slices.MaxFunc(backups, func(a, b Backup) int {
			return cmp.Compare(a.Version, b.Version)
		})
		version = backup.Version
	} else {
		exist := slices.ContainsFunc(backups, func(backup Backup) bool {
			return backup.Version == restoreVersion
		})
		if !exist {
			return fmt.Errorf("backup version %v not found", restoreVersion)
		}
		version = restoreVersion
	}

	dir, err := os.MkdirTemp(tmpDir, "restore-*")
	if err != nil {
		return fmt.Errorf("failed to create temporary dir: %w", err)
	}
	defer os.RemoveAll(dir)
	r, err := fetchBackup(baseID, version)
	if err != nil {
		return fmt.Errorf("failed to fetch backups: %w", err)
	}
	err = restoreBackup(r, dir)
	if err != nil {
		return fmt.Errorf("failed to restore backups: %w", err)
	}

	src := filepath.Join(dir, "base")
	dst := filepath.Join(option.Storage.DataDir, newBaseID)
	_, err = os.Stat(dst)
	if errors.Is(err, fs.ErrNotExist) {
		// do nothing
	} else if err != nil {
		return fmt.Errorf("failed to read stat: %w", err)
	} else {
		return fmt.Errorf("new base id already exists")
	}
	err = os.Rename(src, dst)
	if err != nil {
		return fmt.Errorf("failed to rename base: %w", err)
	}

	return nil
}

// BackupTask represents a synchronous backup task.
// An empty BaseID matches all bases. The size of Err channel should be 1.
// (Sync) Blocking is achived by waiting on the Err channel.
type BackupTask struct {
	BaseID string
	// for create backup API, Async will be true, and Err will be nil.
	Async bool
	Err   chan error
}

func IsBackingUp() bool {
	return isBackingUp
}

func BackupAllBases() error {
	errCh := make(chan error, 1)
	task := BackupTask{Err: errCh}
	select {
	case BackupQueue <- task:
	case <-backgroundBackupCloser.HasBeenClosed():
		return fmt.Errorf("backup goroutine closed")
	}
	select {
	case err := <-errCh:
		return err
	case <-backgroundBackupCloser.HasBeenClosed():
		return fmt.Errorf("backup goroutine closed")
	}
}

func BackupBase(id string) error {
	errCh := make(chan error, 1)
	task := BackupTask{BaseID: id, Err: errCh}
	select {
	case BackupQueue <- task:
	case <-backgroundBackupCloser.HasBeenClosed():
		return fmt.Errorf("backup goroutine closed")
	}
	select {
	case err := <-errCh:
		return err
	case <-backgroundBackupCloser.HasBeenClosed():
		return fmt.Errorf("backup goroutine closed")
	}
}

type backupTaskStatus struct {
	status     string
	finishTime time.Time
}

func BackupBaseWithAsyncTask(id string) error {
	backupTaskStatusMutex.Lock()
	if _, ok := asyncBackupBases[id]; ok {
		backupTaskStatusMutex.Unlock()
		return fmt.Errorf("the base is already in backup")
	}
	asyncBackupBases[id] = struct{}{}
	backupTaskStatusMutex.Unlock()

	select {
	case BackupQueue <- BackupTask{BaseID: id, Async: true}:
		backupTaskStatusMutex.Lock()
		backupTaskRecords[id] = &backupTaskStatus{
			status: "running",
		}
		backupTaskStatusMutex.Unlock()
	case <-backgroundBackupCloser.HasBeenClosed():
		return fmt.Errorf("backup goroutine closed")
	}
	return nil
}

func QueryBackupTask(baseId string) (string, bool) {
	backupTaskStatusMutex.RLock()
	defer backupTaskStatusMutex.RUnlock()
	t, ok := backupTaskRecords[baseId]
	if !ok {
		return "", false
	}
	return t.status, true
}

func cleanBackupTask() {
	backgroundBackupCloser.AddRunning(1)
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	defer backgroundBackupCloser.Done()
	for {
		select {
		case <-backgroundBackupCloser.HasBeenClosed():
			return
		case <-ticker.C:
			doBackupTaskClean()
		}
	}
}

func doBackupTaskClean() {
	backupTaskStatusMutex.Lock()
	defer backupTaskStatusMutex.Unlock()
	for id, t := range backupTaskRecords {
		if t.status == "running" {
			continue
		}
		if time.Since(t.finishTime) > 5*time.Minute {
			delete(backupTaskRecords, id)
		}
	}
}

func backgroundBackup() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background backup goroutine crashed: %v\n%s", err, debug.Stack())
		}
		backgroundBackupCloser.Done()
	}()

	var ch <-chan time.Time
	var execTime time.Time

	// backup_at and backup_interval are mutually exclusive, these two options will not be specified at the same time.
	if option.Backup.BackupAt == "" {
		globalBackupInterval := time.Second * time.Duration(option.Backup.BackupInterval)
		ticker := time.NewTicker(globalBackupInterval)
		defer ticker.Stop()
		ch = ticker.C
	} else {
		var err error
		execTime, err = time.Parse("15:04", option.Backup.BackupAt)
		if err != nil {
			log.Errorf("failed to backup: %v", err)
			return
		}
	}

	for {
		if option.Backup.BackupAt != "" {
			triggerTime := utils.CalculateNextTriggerDuration(execTime)
			ch = time.NewTimer(triggerTime).C
		}
		select {
		// case 1: sync backup tasks issued by backup-all API
		case task := <-BackupQueue:
			isBackingUp = true
			if task.BaseID == "" {
				ids, err := GetBaseList()
				if err != nil {
					err = fmt.Errorf("failed to get base list: %w", err)
					task.Err <- err
					isBackingUp = false
					continue
				}
				for _, id := range ids {
					if !partition.CheckBaseAssigned(id) {
						continue
					}
					err = backupBase(id)
					if err != nil {
						err = fmt.Errorf("failed to backup base %s: %w", id, err)
						break
					}
					// While backing up all bases, we pause for a second, hoping
					// memory will be freed by GC.
					time.Sleep(time.Second)
				}
				task.Err <- err
			} else {
				if task.Async {
					if err := processAsyncBackup(task); err != nil {
						log.Errorf("async backup task failed: %s", err)
					}
				} else {
					if partition.CheckBaseAssigned(task.BaseID) {
						err := backupBase(task.BaseID)
						if err != nil {
							err = fmt.Errorf("failed to backup base %s: %w", task.BaseID, err)
						}
						task.Err <- err
					} else {
						task.Err <- nil
					}
				}
			}
			isBackingUp = false

		// case 2: global base backup tasks triggered by backup_interval or backup_at configs.
		case <-ch:
			isBackingUp = true
			ids, err := GetBaseList()
			if err != nil {
				log.Errorf("failed to backup bases: failed to get base list: %v", err)
				isBackingUp = false
				continue
			}

			for _, id := range ids {
				select {
				case <-backgroundBackupCloser.HasBeenClosed():
					return
				default:
				}

				if !partition.CheckBaseAssigned(id) {
					continue
				}
				err = backupBase(id)
				if err != nil {
					log.Errorf("failed to backup base %s: %v", id, err)
				}
				// While backing up all bases, we pause for a second, hoping
				// memory will be freed by GC.
				time.Sleep(time.Second)
			}
			isBackingUp = false
		// case 3: shutdown
		case <-backgroundBackupCloser.HasBeenClosed():
			return
		}
	}
}

func processAsyncBackup(task BackupTask) error {
	if !partition.CheckBaseAssigned(task.BaseID) {
		backupTaskStatusMutex.Lock()
		backupTaskRecords[task.BaseID] = &backupTaskStatus{
			status:     "failed",
			finishTime: time.Now(),
		}
		delete(asyncBackupBases, task.BaseID)
		backupTaskStatusMutex.Unlock()
		return fmt.Errorf("user backup task failed: the base %s is not assigned", task.BaseID)
	}

	err := backupBase(task.BaseID)
	if err != nil {
		err = fmt.Errorf("failed to backup base %s: %w", task.BaseID, err)
	}

	backupTaskStatusMutex.Lock()
	if err != nil {
		backupTaskRecords[task.BaseID] = &backupTaskStatus{
			status:     "failed",
			finishTime: time.Now(),
		}
	} else {
		backupTaskRecords[task.BaseID] = &backupTaskStatus{
			status:     "success",
			finishTime: time.Now(),
		}
	}
	delete(asyncBackupBases, task.BaseID)
	backupTaskStatusMutex.Unlock()
	return err
}

func backupBase(uuid string) error {
	base, err := GetBase(uuid, false)
	if err != nil {
		return fmt.Errorf("failed to get base %s: %w", uuid, err)
	}
	defer base.Close(true)

	backups, err := listBackups(uuid)
	if err != nil {
		return fmt.Errorf("failed to list backups: %w", err)
	}

	sort.Slice(backups, func(i, j int) bool {
		return backups[i].Version > backups[j].Version
	})
	var latestVersion uint64
	if len(backups) > 0 {
		latestVersion = backups[0].Version
	}
	// If the latest backup version is up to date, we skip backing up this base.
	if latestVersion >= base.db.MaxVersion() {
		return nil
	}

	log.Infof("start to back up base %s", uuid)
	err = putBase(base)
	if err != nil {
		return fmt.Errorf("failed to put base %s: %w", uuid, err)
	}
	log.Infof("end of backing up base %s", uuid)

	err = cleanupBackups(uuid)
	if err != nil {
		return fmt.Errorf("failed to cleanup backups for base %s: %w", uuid, err)
	}

	return nil
}

func putBase(base *Base) error {
	file, err := os.CreateTemp(tmpDir, "backup.*.tmp")
	if err != nil {
		return fmt.Errorf("failed to open temp file: %v", err)
	}
	defer os.Remove(file.Name())
	defer file.Close()

	// We are reducing the buffer file size by using zstd compressor.
	encoder := zstd.NewWriterLevel(file, 3)
	version, err := base.Backup(encoder, 0)
	if err != nil {
		return err
	}
	err = encoder.Close()
	if err != nil {
		return fmt.Errorf("failed to close zstd writer: %w", err)
	}

	_, err = file.Seek(0, io.SeekStart)
	if err != nil {
		return fmt.Errorf("failed to seek file: %v", err)
	}
	decoder := zstd.NewReader(file)
	defer decoder.Close()

	url := fmt.Sprintf("%s/backups/%s/%d", option.Backup.DtableStorageServerUrl, base.ID, version)
	header := map[string][]string{
		"Accept":       {"application/json"},
		"Content-Type": {"application/octet-stream"},
	}

	status, _, err := reqBackup(context.Background(), "PUT", url, header, decoder)
	if err != nil {
		return fmt.Errorf("failed to backup base %s to storage server: %v", base.ID, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("bad response for PUT %s: %d", url, status)
	}

	return nil
}

// restoreBackups restores backups to a base named "base".
// dir parameter is the temporary working directory for restoring.
func restoreBackup(r io.ReadCloser, dir string) error {
	defer r.Close()

	name := filepath.Join(dir, "base")
	opts := badger.DefaultOptions(name)
	opts = opts.WithLoggingLevel(badger.ERROR)
	opts = opts.WithMemTableSize(1024 * 1024 * 1)
	opts = opts.WithValueThreshold(1024 * 1)
	opts = opts.WithNumMemtables(1)
	opts = opts.WithNumLevelZeroTables(64)
	opts = opts.WithNumLevelZeroTablesStall(128)
	opts = opts.WithNumGoroutines(1)
	db, err := badger.Open(opts)
	if err != nil {
		return fmt.Errorf("failed to open db: %w", err)
	}
	defer db.Close()

	err = db.Load(r, 1)
	if err != nil {
		return fmt.Errorf("failed to load db: %w", err)
	}
	err = db.Flatten(1)
	if err != nil {
		return fmt.Errorf("failed to flatten db: %w", err)
	}
	err = db.Sync()
	if err != nil {
		return fmt.Errorf("failed to sync db: %w", err)
	}

	return nil
}

func cleanupBackups(baseID string) error {
	if option.Backup.KeepDays > 0 {
		return cleanupBackupsWithTime(baseID, time.Now())
	}
	return cleanupBackupsWithNum(baseID)
}

func cleanupBackupsWithNum(baseID string) error {
	backups, err := listBackups(baseID)
	if err != nil {
		return fmt.Errorf("failed to list backups: %w", err)
	}

	sort.Slice(backups, func(i, j int) bool {
		return backups[i].Version < backups[j].Version
	})
	keeps := option.Backup.NumOfBackup
	if len(backups) <= keeps {
		return nil
	}
	backups = backups[:len(backups)-keeps]

	for _, backup := range backups {
		err = removeBackup(baseID, backup.Version)
		if err != nil {
			log.Errorf("failed to remove backup %d of base %s: %v", backup.Version, baseID, err)
		}
	}

	return nil
}

func cleanupBackupsWithTime(baseId string, now time.Time) error {
	backups, err := listBackups(baseId)
	if err != nil {
		return fmt.Errorf("failed to list backups: %w", err)
	}

	sort.Slice(backups, func(i, j int) bool {
		return backups[i].CTime < backups[j].CTime
	})
	var frequencyTime int64
	frequencyDays := option.Backup.KeepFrequencyDays
	if frequencyDays > 0 {
		frequencyTime = now.AddDate(0, 0, -frequencyDays).Unix()
	}

	limitTime := int64(0)
	if option.Backup.KeepDays > 0 {
		limitTime = now.AddDate(0, 0, -option.Backup.KeepDays).Unix()
	}
	group := make(map[time.Time][]Backup)
	for _, b := range backups {
		if b.CTime < limitTime {
			err = removeBackup(baseId, b.Version)
			if err != nil {
				log.Errorf("failed to remove backup %d of base %s: %v", b.Version, baseId, err)
			}
			continue
		}
		if b.CTime < frequencyTime {
			t := time.Unix(b.CTime, 0)
			month := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.Local)
			group[month] = append(group[month], b)
		} else {
			break
		}
	}

	// there are not any snapshots were created between KeepDays and KeepFrequencyDays
	if len(group) == 0 {
		return nil
	}

	for _, bs := range group {
		if len(bs) == 1 {
			// each month only one backup, that's ok
			continue
		}

		// the backup is already sorted, so we just keep the last one, that's the newest for that month.
		for _, b := range bs[0 : len(bs)-1] {
			err = removeBackup(baseId, b.Version)
			if err != nil {
				log.Errorf("failed to remove backup %d of base %s: %v", b.Version, baseId, err)
			}
		}
	}

	return nil
}

type BackedUpBase struct {
	ID    string `json:"id"`
	MTime int64  `json:"mtime"`
	Size  int64  `json:"size,string"`
}

// ListBackedUpBases lists all backed up bases.
func ListBackedUpBases() ([]BackedUpBase, error) {
	u := fmt.Sprintf("%s/backed-up-bases", option.Backup.DtableStorageServerUrl)
	status, data, err := utils.HttpCommon(http.MethodGet, u, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get backed up bases: %w", err)
	} else if status != http.StatusOK {
		return nil, fmt.Errorf("bad response for getting backed up bases: %v", status)
	}

	var bases []BackedUpBase
	err = json.Unmarshal(data, &bases)
	if err != nil {
		return nil, fmt.Errorf("failed to parse backed up bases: %w", err)
	}

	return bases, nil
}

type Backup struct {
	Version uint64 `json:"version,string"`
	CTime   int64  `json:"ctime"`
	Size    int64  `json:"size,string"`
}

func listBackups(uuid string) ([]Backup, error) {
	url := option.Backup.DtableStorageServerUrl + "/backups/" + uuid
	status, body, err := utils.HttpCommon("GET", url, nil, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		err := fmt.Errorf("bad response for GET %s: %d", url, status)
		return nil, err
	}
	var backups []Backup
	err = json.Unmarshal(body, &backups)
	if err != nil {
		return nil, err
	}
	return backups, nil
}

func fetchBackup(baseID string, version uint64) (io.ReadCloser, error) {
	u := fmt.Sprintf("%s/backups/%s/%d", option.Backup.DtableStorageServerUrl, baseID, version)
	statusCode, body, err := reqBackup(context.Background(), "GET", u, map[string][]string{}, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create http request: %w", err)
	}
	if statusCode != http.StatusOK {
		body.Close()
		return nil, fmt.Errorf("bad http response: %v", statusCode)
	}
	return body, nil
}

func reqBackup(ctx context.Context, method, url string, header map[string][]string, reader io.Reader) (int, io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return -1, nil, err
	}
	req.Header = header

	rsp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1, nil, err
	}

	if rsp.StatusCode != http.StatusOK {
		return rsp.StatusCode, nil, fmt.Errorf("bad http response: %v", rsp.StatusCode)
	}

	return rsp.StatusCode, rsp.Body, nil
}

func RemoveBackups(dtableID string) error {
	url := fmt.Sprintf("%s/backups/%s", option.Backup.DtableStorageServerUrl, dtableID)
	_, _, err := utils.HttpCommon(http.MethodDelete, url, nil, nil)
	return err
}

func removeBackup(baseID string, version uint64) error {
	u := fmt.Sprintf("%s/backups/%s/%d", option.Backup.DtableStorageServerUrl, baseID, version)
	status, _, err := utils.HttpCommon(http.MethodDelete, u, nil, nil)
	if err != nil {
		return err
	} else if status != http.StatusOK {
		return fmt.Errorf("bad response for removing backup: %v", status)
	}

	return nil
}
