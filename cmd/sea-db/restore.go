package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/kv/pebble"

	"github.com/haiwen/goutils/objclient"
	"github.com/spf13/cobra"
)

func restore(cmd *cobra.Command, args []string) error {
	archivePath, err := restoreArchivePath(cmd.Context(), cmd)
	if err != nil {
		return err
	}
	s3Name, err := cmd.Flags().GetString("s3")
	if err != nil {
		return fmt.Errorf("failed to read restore S3 flag: %w", err)
	}
	if s3Name != "" {
		defer os.Remove(archivePath)
	}

	return pebble.Restore(archivePath)
}

func restoreArchivePath(ctx context.Context, cmd *cobra.Command) (string, error) {
	file, err := cmd.Flags().GetString("file")
	if err != nil {
		return "", fmt.Errorf("failed to read restore file flag: %w", err)
	}
	s3Name, err := cmd.Flags().GetString("s3")
	if err != nil {
		return "", fmt.Errorf("failed to read restore S3 flag: %w", err)
	}
	if (file == "" && s3Name == "") || (file != "" && s3Name != "") {
		return "", fmt.Errorf("exactly one of --file or --s3 must be specified")
	}

	if err := option.Load(); err != nil {
		return "", fmt.Errorf("failed to load options: %w", err)
	}
	if option.Storage.Backend != "pebble" {
		return "", fmt.Errorf("restore requires SEADB_STORAGE_BACKEND=pebble")
	}

	if file != "" {
		info, err := os.Stat(file)
		if err != nil {
			return "", fmt.Errorf("failed to stat backup archive: %w", err)
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("backup archive must be a regular file: %s", file)
		}
		return file, nil
	}

	return downloadS3Archive(ctx, s3Name)
}

func downloadS3Archive(ctx context.Context, name string) (string, error) {
	key, err := pebbleBackupS3Key(option.PebbleBackup.S3Prefix, name)
	if err != nil {
		return "", err
	}
	if option.PebbleBackup.S3Bucket == "" {
		return "", fmt.Errorf("SEADB_PEBBLE_BACKUP_S3_BUCKET must be specified for S3 restore")
	}
	if option.PebbleBackup.S3KeyID == "" {
		return "", fmt.Errorf("SEADB_PEBBLE_BACKUP_S3_KEY_ID must be specified for S3 restore")
	}
	if option.PebbleBackup.S3Key == "" {
		return "", fmt.Errorf("SEADB_PEBBLE_BACKUP_S3_KEY must be specified for S3 restore")
	}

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
	})
	if err != nil {
		return "", fmt.Errorf("failed to create S3 client: %w", err)
	}

	reader, err := client.Read(ctx, key)
	if err != nil {
		return "", fmt.Errorf("failed to read backup archive from S3: %w", err)
	}
	defer reader.Close()

	tmpDir := filepath.Join(option.Storage.DataDir, "tmp")
	if err := os.MkdirAll(tmpDir, 0777); err != nil {
		return "", fmt.Errorf("failed to create tmp directory: %w", err)
	}
	archive, err := os.CreateTemp(tmpDir, "restore-*.zip")
	if err != nil {
		return "", fmt.Errorf("failed to create temporary backup archive: %w", err)
	}
	archivePath := archive.Name()
	defer func() {
		if err != nil {
			os.Remove(archivePath)
		}
	}()

	_, err = io.Copy(archive, reader)
	if err != nil {
		archive.Close()
		return "", fmt.Errorf("failed to download backup archive: %w", err)
	}
	err = archive.Close()
	if err != nil {
		return "", fmt.Errorf("failed to close temporary backup archive: %w", err)
	}
	return archivePath, nil
}

func pebbleBackupS3Key(prefix, name string) (string, error) {
	if name == "" || strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("S3 backup archive name must be relative to the configured prefix")
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return prefix + name, nil
}
