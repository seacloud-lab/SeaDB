package pebble

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/seafileltd/sea-db/storage/kv/driver"
	"github.com/seafileltd/sea-db/utils"

	"github.com/cockroachdb/pebble/v2"
)

const (
	batchSize int = 100
)

func (base *KVBase) Add(key []byte, num int64) error {
	wtx, err := base.newWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	val, found, err := wtx.Get(key)
	if err != nil {
		return err
	} else if !found {
		val = make([]byte, 8)
	}

	n := int64(binary.LittleEndian.Uint64(val))
	n += num
	binary.LittleEndian.PutUint64(val, uint64(n))
	wtx.Set(key, val)

	return wtx.Commit()
}

type Scanner interface {
	NewIter(*pebble.IterOptions) (*pebble.Iterator, error)
}

func scan(scanner Scanner, prefix, start []byte, reverse bool) utils.Iter2[[]byte, []byte] {
	return utils.NewIter2(func(yield func([]byte, []byte) bool) error {
		lower, upper := makeBounds(prefix)
		if start != nil {
			if !bytes.HasPrefix(start, prefix) {
				return fmt.Errorf("start key (%#v) must match the prefix (%#v)", string(start), string(prefix))
			}

			if !reverse {
				lower = start
			} else {
				// In reverse scan, the end key is exclusive, so we need to
				// increase it to include the start key.
				upper = strinc(start)
			}
		}

		options := pebble.IterOptions{
			LowerBound: lower,
			UpperBound: upper,
		}
		iter, err := scanner.NewIter(&options)
		if err != nil {
			return fmt.Errorf("failed to create iterator: %w", err)
		}
		defer iter.Close()

		if !reverse {
			for iter.First(); iter.Valid(); iter.Next() {
				k := bytes.Clone(iter.Key())
				v := bytes.Clone(iter.Value())
				if !yield(k, v) {
					return nil
				}
			}
		} else {
			for iter.Last(); iter.Valid(); iter.Prev() {
				k := bytes.Clone(iter.Key())
				v := bytes.Clone(iter.Value())
				if !yield(k, v) {
					return nil
				}
			}
		}
		if err := iter.Error(); err != nil {
			return fmt.Errorf("failed to iterate: %w", err)
		}

		return nil
	})
}

type Batch struct {
	base *KVBase

	keys [][]byte
	vals [][]byte
	dels []bool

	err error
}

func (base *KVBase) NewBatch() driver.Batch {
	var batch Batch
	batch.base = base
	return &batch
}

func (batch *Batch) Close() {
}

func (batch *Batch) Set(key, val []byte) {
	if batch.err != nil {
		return
	}

	batch.keys = append(batch.keys, key)
	batch.vals = append(batch.vals, val)
	batch.dels = append(batch.dels, false)

	if len(batch.keys) >= batchSize {
		batch.flush(false)
	}
}

func (batch *Batch) Delete(key []byte) {
	if batch.err != nil {
		return
	}

	batch.keys = append(batch.keys, key)
	batch.vals = append(batch.vals, nil)
	batch.dels = append(batch.dels, true)

	if len(batch.keys) >= batchSize {
		batch.flush(false)
	}
}

func (batch *Batch) Commit() error {
	if batch.err != nil {
		return batch.err
	}
	batch.flush(true)
	return batch.err
}

func (batch *Batch) Error() error {
	return batch.err
}

func (batch *Batch) flush(sync bool) {
	err := batch.base.wtxLock.Lock()
	if err != nil {
		batch.err = err
		return
	}
	defer batch.base.wtxLock.Unlock()

	tx := database.NewBatch()
	defer tx.Close()

	for i, key := range batch.keys {
		var err error
		key = batch.base.makeDataKey(key)

		if batch.dels[i] {
			err = tx.Delete(key, pebble.NoSync)
		} else {
			err = tx.Set(key, batch.vals[i], pebble.NoSync)
		}
		if err != nil {
			batch.err = fmt.Errorf("failed to set/delete key %#v: %w", string(key), err)
			return
		}
	}

	if sync {
		err = tx.Commit(pebble.Sync)
	} else {
		err = tx.Commit(pebble.NoSync)
	}
	if err != nil {
		batch.err = fmt.Errorf("failed to commit: %w", err)
		return
	}

	batch.keys = batch.keys[:0]
	batch.vals = batch.vals[:0]
	batch.dels = batch.dels[:0]
}

type Sequence struct {
	base *KVBase
	key  []byte
}

func (base *KVBase) NewSequence(key []byte) (driver.Sequence, error) {
	var seq Sequence
	seq.base = base
	seq.key = key
	return &seq, nil
}

func (seq *Sequence) Next() (uint64, error) {
	wtx, err := seq.base.newWTX()
	if err != nil {
		return 0, err
	}
	defer wtx.Close()

	val, found, err := wtx.Get(seq.key)
	if err != nil {
		return 0, err
	} else if !found {
		val = make([]byte, 8)
	}

	if len(val) != 8 {
		return 0, fmt.Errorf("sequence key %#v has invalid value", string(seq.key))
	}

	n := int64(binary.LittleEndian.Uint64(val))
	n++
	binary.LittleEndian.PutUint64(val, uint64(n))
	wtx.Set(seq.key, val)

	err = wtx.Commit()
	if err != nil {
		return 0, err
	}

	return uint64(n), nil
}
