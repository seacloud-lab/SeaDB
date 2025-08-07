package fkv

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/dgraph-io/badger/v3"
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
	it := fkv.NewIterator(badger.IteratorOptions{})
	defer it.Close()

	var buf []byte
	for it.Seek(nil); it.Valid(); it.Next() {
		key := it.Item().Key()
		val, _ := it.Item().ValueCopy(nil)

		buf = buf[:0]
		buf = protowire.AppendBytes(buf, key)
		buf = protowire.AppendBytes(buf, val)
		w.Write(buf)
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

	for {
		more, err := kv.restoreData(buf)
		if err != nil {
			return err
		} else if !more {
			break
		}
	}

	return nil
}

func (fkv *FKV) restoreData(r *bufio.Reader) (bool, error) {
	wtx, err := fkv.beginWTX()
	if err != nil {
		return false, err
	}
	defer wtx.close()

	more, err := fkv.restoreBatch(r, wtx, batchSize)
	if err != nil {
		return false, err
	}

	err = wtx.Commit()
	if err != nil {
		return false, err
	}

	return more, nil
}

func (fkv *FKV) restoreBatch(r *bufio.Reader, wtx *WTX, size int) (bool, error) {
	for range size {
		key, err := consumeBytes(r)
		if err != nil {
			return false, err
		} else if key == nil {
			return false, nil
		}
		val, err := consumeBytes(r)
		if err != nil {
			return false, err
		} else if val == nil {
			return false, io.ErrUnexpectedEOF
		}
		key = fkv.makeDataKey(key)
		wtx.Set(fdb.Key(key), val)
	}
	return true, nil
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
