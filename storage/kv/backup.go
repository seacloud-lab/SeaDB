package kv

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/seafileltd/sea-db/storage/kv/driver"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// backupFormat is the version of the backup format.
	// It is used to ensure compatibility when restoring backups.
	// Increment this value when the backup format changes.
	backupFormat uint64 = 1
)

var (
	// backupMagic is a magic number used to identify the backup file format.
	// It should be unique and not conflict with any other file formats.
	// This is used to verify that the file being read is indeed a backup file.
	// The magic number is 8 bytes long.
	backupMagic = []byte("B7FBE3D1")
)

func (base *KVBase) Backup(w io.Writer) error {
	buf := bufio.NewWriter(w)
	buf.Write(backupMagic)
	buf.Write(protowire.AppendFixed64(nil, backupFormat))

	err := base.backupData(buf)
	if err != nil {
		return err
	}

	// Write the end of the backup file.
	// This is a sentinel value to indicate the end of the backup data.
	// It is used to ensure that the reader knows when to stop reading.
	// We use math.MaxUint64 as a special value to indicate the end.
	buf.Write(protowire.AppendVarint(nil, math.MaxUint64))

	err = buf.Flush()
	if err != nil {
		return err
	}

	return nil
}

func (base *KVBase) backupData(w io.Writer) error {
	rtx, err := base.NewRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	var buf []byte
	it := rtx.Scan(nil, nil, false)
	for key, val := range it.Range() {
		buf = buf[:0]
		buf = protowire.AppendBytes(buf, key)
		buf = protowire.AppendBytes(buf, val)
		_, err := w.Write(buf)
		if err != nil {
			return err
		}
	}
	if it.Error() != nil {
		return fmt.Errorf("failed to scan: %w", it.Error())
	}

	return nil
}

func Restore(baseID string, r io.Reader) error {
	buf := bufio.NewReaderSize(r, 1<<20)

	var head [8]byte
	_, err := io.ReadFull(buf, head[:])
	if err != nil {
		return err
	}
	if !bytes.Equal(head[:], backupMagic) {
		return fmt.Errorf("invalid backup file")
	}
	_, err = io.ReadFull(buf, head[:])
	if err != nil {
		return err
	}
	version, _ := protowire.ConsumeFixed64(head[:])
	if version != backupFormat {
		return fmt.Errorf("unknown backup format")
	}

	base, err := backend.OpenBase(baseID)
	if errors.Is(err, ErrBaseNotFound) {
		// continue
	} else if err != nil {
		return err
	} else {
		base.Close()
		return fmt.Errorf("base %s already exists", baseID)
	}
	base, err = backend.CreateBase(baseID, nil)
	if err != nil {
		return err
	}
	defer base.Close()

	err = restoreData(buf, base)
	if err != nil {
		return err
	}

	return nil
}

func restoreData(r *bufio.Reader, base driver.KVBase) error {
	batch := base.NewBatch()

	for {
		key, end, err := consumeBytes(r)
		if err != nil {
			return err
		} else if end {
			break
		}
		val, end, err := consumeBytes(r)
		if err != nil {
			return err
		} else if end {
			return io.ErrUnexpectedEOF
		}

		batch.Set(key, val)

		err = batch.Error()
		if err != nil {
			return err
		}
	}

	err := batch.Commit()
	if err != nil {
		return err
	}

	return nil
}

func consumeBytes(r *bufio.Reader) ([]byte, bool, error) {
	buf, err := r.Peek(10)
	if err != nil {
		return nil, false, err
	}
	len, n := protowire.ConsumeVarint(buf)
	if n < 0 {
		return nil, false, fmt.Errorf("invalid data")
	} else if len == math.MaxUint64 {
		return nil, true, nil
	}

	data := make([]byte, n+int(len))
	_, err = io.ReadFull(r, data)
	if err != nil {
		return nil, false, err
	}
	data, n = protowire.ConsumeBytes(data)
	if n < 0 {
		return nil, false, fmt.Errorf("invalid data")
	}

	return data, false, nil
}
