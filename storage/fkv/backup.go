package fkv

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"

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

func (fkv *FKV) Backup(w io.Writer) (uint64, error) {
	version, err := fkv.MaxVersion()
	if err != nil {
		return 0, err
	}

	buf := bufio.NewWriter(w)
	buf.Write(backupMagic)
	buf.Write(protowire.AppendFixed64(nil, backupFormat))

	err = fkv.backupData(buf)
	if err != nil {
		return 0, err
	}

	// Write the end of the backup file.
	// This is a sentinel value to indicate the end of the backup data.
	// It is used to ensure that the reader knows when to stop reading.
	// We use math.MaxUint64 as a special value to indicate the end.
	buf.Write(protowire.AppendVarint(nil, math.MaxUint64))

	err = buf.Flush()
	if err != nil {
		return 0, err
	}

	return version, nil
}

func (fkv *FKV) backupData(w io.Writer) error {
	rtx, err := fkv.NewRTX()
	if err != nil {
		return err
	}
	defer rtx.Close()

	it, err := fkv.NewIterator(false, rtx)
	if err != nil {
		return err
	}
	defer it.Close()

	var buf []byte
	for it.Seek(nil); it.Valid(); it.Next() {
		key := it.Item().Key()
		val, _ := it.Item().ValueCopy(nil)

		buf = buf[:0]
		buf = protowire.AppendBytes(buf, key)
		buf = protowire.AppendBytes(buf, val)
		_, err := w.Write(buf)
		if err != nil {
			return err
		}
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

	kv, err := Open(baseID, true)
	if err != nil {
		return err
	}
	defer kv.Close()

	version, err = kv.MaxVersion()
	if err != nil {
		return err
	} else if version != 0 {
		return fmt.Errorf("base %v is not empty", baseID)
	}

	err = kv.restoreData(buf)
	if err != nil {
		return err
	}

	return nil
}

func (fkv *FKV) restoreData(r *bufio.Reader) error {
	bw := fkv.NewBatchWriter()

	for {
		key, err := consumeBytes(r)
		if err != nil {
			return err
		} else if key == nil {
			break
		}
		val, err := consumeBytes(r)
		if err != nil {
			return err
		} else if val == nil {
			return io.ErrUnexpectedEOF
		}

		bw.Set(key, val)

		err = bw.Error()
		if err != nil {
			return err
		}
	}

	err := bw.Flush()
	if err != nil {
		return err
	}

	return nil
}

func consumeBytes(r *bufio.Reader) ([]byte, error) {
	buf, err := r.Peek(10)
	if err != nil {
		return nil, err
	}
	len, n := protowire.ConsumeVarint(buf)
	if n < 0 {
		return nil, fmt.Errorf("invalid data")
	} else if len == math.MaxUint64 {
		return nil, nil
	}
	buf, err = r.Peek(n + int(len))
	if err != nil {
		return nil, err
	}
	data, n := protowire.ConsumeBytes(buf)
	if n < 0 {
		return nil, fmt.Errorf("invalid data")
	}
	data = bytes.Clone(data)
	r.Discard(n)
	return data, nil
}
