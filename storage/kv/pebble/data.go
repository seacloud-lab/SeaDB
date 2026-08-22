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

func (base *KVBase) Get(key []byte) ([]byte, bool, error) {
	val, ref, err := database.Get(base.makeDataKey(key))
	if err == pebble.ErrNotFound {
		return nil, false, nil
	} else if err != nil {
		return nil, false, fmt.Errorf("failed to get key %#v: %w", string(key), err)
	}
	data := bytes.Clone(val)
	ref.Close()
	return data, true, nil
}

func (base *KVBase) Set(key, val []byte) error {
	err := database.Set(base.makeDataKey(key), val, pebble.Sync)
	if err != nil {
		return fmt.Errorf("failed to set key %#v: %w", string(key), err)
	}
	return nil
}

func (base *KVBase) Delete(key []byte) error {
	err := database.Delete(base.makeDataKey(key), pebble.Sync)
	if err != nil {
		return fmt.Errorf("failed to delete key %#v: %w", string(key), err)
	}
	return nil
}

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
	tx   *pebble.Batch
	err  error

	updates int
}

func (base *KVBase) NewBatch() driver.Batch {
	var batch Batch
	batch.base = base
	batch.tx = database.NewBatch()
	return &batch
}

func (batch *Batch) Close() {
	batch.tx.Close()
}

func (batch *Batch) Set(key, val []byte) {
	if batch.err != nil {
		return
	}
	err := batch.tx.Set(batch.base.makeDataKey(key), val, pebble.NoSync)
	if err != nil {
		batch.err = fmt.Errorf("failed to set key %#v: %w", string(key), err)
		return
	}

	batch.updates++
	if batch.updates >= batchSize {
		err := batch.tx.Commit(pebble.NoSync)
		if err != nil {
			batch.err = fmt.Errorf("failed to commit batch: %w", err)
			return
		}
		batch.tx.Close()
		batch.tx = database.NewBatch()
		batch.updates = 0
	}
}

func (batch *Batch) Delete(key []byte) {
	if batch.err != nil {
		return
	}
	err := batch.tx.Delete(batch.base.makeDataKey(key), pebble.NoSync)
	if err != nil {
		batch.err = fmt.Errorf("failed to delete key %#v: %w", string(key), err)
		return
	}

	batch.updates++
	if batch.updates >= batchSize {
		err := batch.tx.Commit(pebble.NoSync)
		if err != nil {
			batch.err = fmt.Errorf("failed to commit batch: %w", err)
			return
		}
		batch.tx.Close()
		batch.tx = database.NewBatch()
		batch.updates = 0
	}
}

func (batch *Batch) Commit() error {
	if batch.err != nil {
		return batch.err
	}
	err := batch.tx.Commit(pebble.Sync)
	if err != nil {
		return fmt.Errorf("failed to commit batch: %w", err)
	}
	return nil
}

func (batch *Batch) Error() error {
	return batch.err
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
