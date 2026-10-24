package worker

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/dgraph-io/ristretto/z"
	"github.com/haiwen/goutils/objclient"
	log "github.com/sirupsen/logrus"
)

type pebbleBackupWorker struct {
	closer   *z.Closer
	backupAt string
}

type backupArchive struct {
	name     string
	createAt time.Time
}

func newPebbleBackupWorker(backupAt string) *pebbleBackupWorker {
	return &pebbleBackupWorker{
		closer:   z.NewCloser(1),
		backupAt: backupAt,
	}
}

func (worker *pebbleBackupWorker) Shutdown() {
	worker.closer.SignalAndWait()
}

func (worker *pebbleBackupWorker) run() {
	defer worker.closer.Done()

	backupTime, err := time.Parse("15:04", worker.backupAt)
	if err != nil {
		log.Errorf("failed to schedule Pebble backup: %v", err)
		return
	}

	for {
		now := time.Now()
		nextTime := time.Date(
			now.Year(), now.Month(), now.Day(),
			backupTime.Hour(), backupTime.Minute(), 0, 0,
			now.Location(),
		)
		if !nextTime.After(now) {
			nextTime = nextTime.AddDate(0, 0, 1)
		}

		select {
		case <-time.NewTimer(time.Until(nextTime)).C:
			start := time.Now()
			log.Info("begin to backup pebble")
			err = worker.backup(worker.closer.Ctx())
			if err != nil {
				log.Errorf("failed to backup pebble: %v", err)
			} else {
				log.Infof("end to backup pebble, elapsed %s", time.Since(start))
			}

		case <-worker.closer.HasBeenClosed():
			return
		}
	}
}

func (worker *pebbleBackupWorker) backup(ctx context.Context) error {
	name := fmt.Sprintf("seadb_backup_%v.zip", time.Now().UTC().Format("20060102T150405Z"))
	archivePath := filepath.Join(option.Storage.DataDir, "tmp", name)
	err := os.MkdirAll(filepath.Dir(archivePath), 0777)
	if err != nil {
		return fmt.Errorf("failed to create tmp directory: %w", err)
	}
	defer os.RemoveAll(archivePath)

	err = kv.Backup(archivePath)
	if err != nil {
		return fmt.Errorf("failed to backup kv: %w", err)
	}

	switch option.PebbleBackup.Storage {
	case "local":
		return worker.backupLocal(archivePath, name)
	case "s3":
		return worker.backupS3(ctx, archivePath, name)
	default:
		return fmt.Errorf("unsupported Pebble backup storage: %s", option.PebbleBackup.Storage)
	}
}

func (worker *pebbleBackupWorker) backupLocal(archivePath, name string) error {
	err := os.MkdirAll(option.PebbleBackup.LocalDir, 0777)
	if err != nil {
		return fmt.Errorf("failed to create local backup directory: %w", err)
	}
	err = os.Rename(archivePath, filepath.Join(option.PebbleBackup.LocalDir, name))
	if err != nil {
		return fmt.Errorf("failed to create local backup: %w", err)
	}

	var archives []backupArchive
	items, err := os.ReadDir(option.PebbleBackup.LocalDir)
	if err != nil {
		return fmt.Errorf("failed to list backup directory: %w", err)
	}
	for _, item := range items {
		if item.IsDir() {
			continue
		}
		archive := backupArchive{name: item.Name()}
		if !worker.parseArchiveName(&archive) {
			continue
		}
		archives = append(archives, archive)
	}
	for _, name := range worker.expired(archives) {
		err := os.Remove(filepath.Join(option.PebbleBackup.LocalDir, name))
		if err != nil {
			return fmt.Errorf("failed to remove local backup %v: %w", name, err)
		}
	}

	return nil
}

func (worker *pebbleBackupWorker) backupS3(ctx context.Context, archivePath, name string) error {
	prefix := option.PebbleBackup.S3Prefix
	if prefix != "" && prefix[len(prefix)-1] != '/' {
		prefix = prefix + "/"
	}
	key := prefix + name

	client, err := objclient.NewS3Client(objclient.S3Config{
		Endpoint:         option.PebbleBackup.S3Host,
		Region:           option.PebbleBackup.S3AWSRegion,
		HTTPS:            option.PebbleBackup.S3UseHTTPS,
		Bucket:           option.PebbleBackup.S3Bucket,
		PathStyleRequest: option.PebbleBackup.S3PathStyleRequest,
		KeyID:            option.PebbleBackup.S3KeyID,
		Key:              option.PebbleBackup.S3Key,
		V4Signature:      option.PebbleBackup.S3UseV4Signature,
		SSECKey:          option.PebbleBackup.S3SSECKey,
		PartSize:         option.PebbleBackup.S3PartSize,
	})
	if err != nil {
		return fmt.Errorf("failed to create S3 client: %w", err)
	}
	archive, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("failed to open backup archive: %w", err)
	}
	defer archive.Close()
	info, err := archive.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat backup archive: %w", err)
	}
	err = client.Write(ctx, key, bufio.NewReader(archive),
		&objclient.WriteOptions{Size: info.Size()},
	)
	if err != nil {
		return fmt.Errorf("failed to upload backup archive: %w", err)
	}

	var archives []backupArchive
	items, err := client.List(ctx, prefix)
	if err != nil {
		return fmt.Errorf("failed to list backup objects: %w", err)
	}
	for _, item := range items {
		name := strings.TrimPrefix(item.Key, prefix)
		archive := backupArchive{name: name}
		if !worker.parseArchiveName(&archive) {
			continue
		}
		archives = append(archives, archive)
	}
	for _, name := range worker.expired(archives) {
		err := client.Remove(ctx, prefix+name)
		if err != nil {
			return fmt.Errorf("failed to remove backup objects: %w", err)
		}
	}

	return nil
}

func (worker *pebbleBackupWorker) parseArchiveName(archive *backupArchive) bool {
	const (
		prefix = "seadb_backup_"
		suffix = ".zip"
		layout = "20060102T150405Z"
	)

	if !strings.HasPrefix(archive.name, prefix) {
		return false
	}
	if !strings.HasSuffix(archive.name, suffix) {
		return false
	}
	name := strings.TrimPrefix(archive.name, prefix)
	name = strings.TrimSuffix(name, suffix)
	t, err := time.Parse(layout, name)
	if err != nil {
		return false
	}
	archive.createAt = t

	return true
}

func (worker *pebbleBackupWorker) expired(archives []backupArchive) []string {
	var names []string

	if option.PebbleBackup.KeepDays > 0 {
		cutoff := time.Now().UTC().AddDate(0, 0, -option.PebbleBackup.KeepDays)
		for _, archive := range archives {
			if archive.createAt.Before(cutoff) {
				names = append(names, archive.name)
			}
		}
	} else {
		if len(archives) <= option.PebbleBackup.KeepNum {
			return nil
		}

		slices.SortFunc(archives, func(a, b backupArchive) int {
			return a.createAt.Compare(b.createAt)
		})
		n := len(archives) - option.PebbleBackup.KeepNum
		for _, archive := range archives[:n] {
			names = append(names, archive.name)
		}
	}

	return names
}
