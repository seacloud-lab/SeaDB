package pebble

import (
	"archive/zip"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	log "github.com/sirupsen/logrus"
)

func (d *Driver) Backup(name string) error {
	checkpointDir := filepath.Join(option.Storage.DataDir, "tmp", "checkpoint")
	err := os.RemoveAll(checkpointDir)
	if err != nil {
		return fmt.Errorf("failed to clean checkpoint dir: %w", err)
	}
	err = os.MkdirAll(filepath.Dir(checkpointDir), 0777)
	if err != nil {
		return fmt.Errorf("failed to create checkpoint parent directory: %w", err)
	}
	err = database.Checkpoint(checkpointDir, pebble.WithFlushedWAL())
	if err != nil {
		return fmt.Errorf("failed to create pebble checkpoint: %w", err)
	}
	defer os.RemoveAll(checkpointDir)
	log.Info("Pebble checkpoint created successfully")

	root := os.DirFS(checkpointDir)
	file, err := os.Create(name)
	if err != nil {
		return fmt.Errorf("failed to create file %v: %w", name, err)
	}
	defer file.Close()
	archive := zip.NewWriter(file)

	err = fs.WalkDir(root, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("failed to walk fs: %w", err)
		}
		if entry.IsDir() {
			return nil
		}
		return d.backupFile(root, path, archive)
	})
	if err != nil {
		return err
	}

	err = archive.Close()
	if err != nil {
		return fmt.Errorf("failed to close archive: %w", err)
	}

	log.Info("Pebble backup file created successfully")
	return nil
}

func (d *Driver) backupFile(root fs.FS, path string, archive *zip.Writer) error {
	file, err := root.Open(path)
	if err != nil {
		return fmt.Errorf("failed to open file %v: %w", path, err)
	}
	defer file.Close()
	writer, err := archive.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create file in archive: %w", err)
	}
	_, err = io.Copy(writer, file)
	if err != nil {
		return fmt.Errorf("failed to copy file to archive: %w", err)
	}
	return nil
}

func Restore(archivePath string) error {
	items, err := os.ReadDir(filepath.Join(option.Storage.DataDir, "base"))
	if os.IsNotExist(err) {
		// do nothing
	} else if err != nil {
		return fmt.Errorf("failed to read dir %v: %w", archivePath, err)
	} else if len(items) != 0 {
		return fmt.Errorf("data directory is not empty")
	}

	restorePath := filepath.Join(option.Storage.DataDir, "tmp", "restore")
	err = os.RemoveAll(restorePath)
	if err != nil {
		return fmt.Errorf("failed to clean restore path %v: %w", restorePath, err)
	}
	err = os.MkdirAll(restorePath, 0777)
	if err != nil {
		return fmt.Errorf("failed to create restore path %v: %w", restorePath, err)
	}
	defer os.RemoveAll(restorePath)

	err = unpackArchive(archivePath, restorePath)
	if err != nil {
		return fmt.Errorf("failed to unpack archive: %w", err)
	}

	desc, err := pebble.Peek(restorePath, vfs.Default)
	if err != nil {
		return fmt.Errorf("failed to validate restored Pebble database: %w", err)
	}
	if !desc.Exists {
		return fmt.Errorf("failed to validate restored Pebble database: no database found")
	}

	err = os.Rename(restorePath, filepath.Join(option.Storage.DataDir, "base"))
	if err != nil {
		return fmt.Errorf("failed to replace database: %w", err)
	}

	return nil
}

func unpackArchive(archivePath, restorePath string) error {
	archive, err := zip.OpenReader(archivePath)
	if err != nil {
		return fmt.Errorf("failed to open archive %v: %w", archivePath, err)
	}
	defer archive.Close()

	root, err := os.OpenRoot(restorePath)
	if err != nil {
		return fmt.Errorf("failed to open restore root: %w", err)
	}

	for _, file := range archive.File {
		err = unpackArchiveFile(file, root)
		if err != nil {
			return fmt.Errorf("failed to unpack archive entry: %w", err)
		}
	}

	return nil
}

func unpackArchiveFile(file *zip.File, root *os.Root) error {
	writer, err := root.Create(file.Name)
	if err != nil {
		return fmt.Errorf("failed to create restored file: %w", err)
	}
	defer writer.Close()

	reader, err := file.Open()
	if err != nil {
		return fmt.Errorf("failed to open archive entry: %w", err)
	}
	defer reader.Close()

	_, err = io.Copy(writer, reader)
	if err != nil {
		return fmt.Errorf("failed to copy archive entry: %w", err)
	}

	return nil
}
