package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	schemapb "github.com/seafileltd/sea-db/engine/sqltypes/schema"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/DataDog/zstd"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// ChunkSize defines size of each chunk.
	ChunkSize = 100000
	// Values larger than ChunkThreshold will be split into multiple chunks and stored separately.
	ChunkThreshold    = 1000
	chunkKeyPrefixLen = 1 + 4 + 4 + 8
	chunkKeyLen       = 1 + 4 + 4 + 8 + 8

	vectorizedFetchRows int = 50
)

type ChunkGroup struct {
	// Size is the total size of the original encoded value before splitting.
	Size   int
	Chunks []*Chunk
}

type Chunk struct {
	Id        int64
	ColumnKey string
	Seq       int64
	Data      []byte
}

// chunkValueIfNeeded converts a value into a protobuf representation.
// If the value exceeds ChunkThreshold, it will be stored externally as chunks
// and the returned value will contain a ChunkOrValue message referencing
// the chunk group.
func chunkValueIfNeeded(pk uint64, columnKey string, needCompress bool, value any, group *ChunkGroup) (protoreflect.Value, error) {
	switch x := value.(type) {
	case string:
		return chunkStringIfNeeded(pk, columnKey, needCompress, x, group)
	case *sqltypes.SQLSlice:
		if x.ElmtKind != sqltypes.KindString && x.ElmtKind != sqltypes.KindFloat64 &&
			x.ElmtKind != sqltypes.KindInt && x.ElmtKind != sqltypes.KindTime &&
			x.ElmtKind != sqltypes.KindBool && x.ElmtKind != sqltypes.KindFloat32 {
			return protoreflect.Value{}, fmt.Errorf("unsupported elment kind %v", x.ElmtKind)
		}

		return chunkListIfNeeded(pk, columnKey, x, group)
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported value type")
	}
}

func chunkStringIfNeeded(pk uint64, columnKey string, needCompress bool, value string, group *ChunkGroup) (protoreflect.Value, error) {
	if len(value) > ChunkThreshold {
		chunkId := int64(pk)

		valueMessage, err := encodeStringMessage(needCompress, value)
		if err != nil {
			return protoreflect.Value{}, err
		}

		v, err := proto.Marshal(valueMessage)
		if err != nil {
			return protoreflect.Value{}, err
		}

		size := (len(v) + ChunkSize - 1) / ChunkSize
		chunks := make([]*Chunk, size)
		for i := range chunks {
			start := i * ChunkSize
			end := start + ChunkSize
			if end > len(v) {
				end = len(v)
			}

			chunks[i] = &Chunk{
				Id:        chunkId,
				ColumnKey: columnKey,
				Seq:       int64(i),
				Data:      v[start:end],
			}
		}
		group.Chunks = append(group.Chunks, chunks...)
		group.Size += len(v)
		chunkMessage := encodeChunkMessage(chunkId, columnKey)
		chunkOrValue := &schemapb.ChunkOrValue{
			Data: &schemapb.ChunkOrValue_InlineChunk{
				InlineChunk: chunkMessage,
			},
		}
		return protoreflect.ValueOfMessage(chunkOrValue.ProtoReflect()), nil
	} else {
		valueMessage, err := encodeStringMessage(needCompress, value)
		if err != nil {
			return protoreflect.Value{}, err
		}

		chunkOrValue := &schemapb.ChunkOrValue{
			Data: &schemapb.ChunkOrValue_InlineValue{
				InlineValue: valueMessage,
			},
		}
		return protoreflect.ValueOfMessage(chunkOrValue.ProtoReflect()), nil
	}
}

func encodeChunkMessage(chunkId int64, columnKey string) *schemapb.Chunk {
	return &schemapb.Chunk{
		ChunkId:   chunkId,
		ColumnKey: columnKey,
	}
}

// encodeString serializes a string into a Value protobuf message.
func encodeStringMessage(needCompress bool, value string) (*schemapb.Value, error) {
	if needCompress {
		compressed, err := zstd.CompressLevel(nil, []byte(value), 3)
		if err != nil {
			return nil, err
		}

		return &schemapb.Value{
			Kind: &schemapb.Value_Compressed{
				Compressed: &schemapb.Compressed{
					Text: compressed,
				},
			},
		}, nil
	}

	return &schemapb.Value{
		Kind: &schemapb.Value_StringValue{
			StringValue: value,
		},
	}, nil
}

func chunkListIfNeeded(pk uint64, columnKey string, slice *sqltypes.SQLSlice, group *ChunkGroup) (protoreflect.Value, error) {
	listMessage := encodeListMessage(slice)

	if sqltypes.SizeOf(slice) > ChunkThreshold {
		chunkId := int64(pk)

		v, err := proto.Marshal(listMessage)
		if err != nil {
			return protoreflect.Value{}, err
		}

		size := (len(v) + ChunkSize - 1) / ChunkSize
		chunks := make([]*Chunk, size)
		for i := range chunks {
			start := i * ChunkSize
			end := start + ChunkSize
			if end > len(v) {
				end = len(v)
			}

			chunks[i] = &Chunk{
				Id:        chunkId,
				ColumnKey: columnKey,
				Seq:       int64(i),
				Data:      v[start:end],
			}
		}
		group.Chunks = append(group.Chunks, chunks...)
		group.Size += len(v)
		chunkMessage := encodeChunkMessage(chunkId, columnKey)
		chunkOrValue := &schemapb.ChunkOrValue{
			Data: &schemapb.ChunkOrValue_InlineChunk{
				InlineChunk: chunkMessage,
			},
		}
		return protoreflect.ValueOfMessage(chunkOrValue.ProtoReflect()), nil
	} else {
		chunkOrValue := &schemapb.ChunkOrValue{
			Data: &schemapb.ChunkOrValue_InlineValue{
				InlineValue: listMessage,
			},
		}
		return protoreflect.ValueOfMessage(chunkOrValue.ProtoReflect()), nil
	}
}

func encodeListMessage(slice *sqltypes.SQLSlice) *schemapb.Value {
	values := make([]*schemapb.Value, len(slice.Elements))

	for i, e := range slice.Elements {
		values[i] = pbValueByKind(slice.ElmtKind, e)
	}

	return &schemapb.Value{
		Kind: &schemapb.Value_ListValue{
			ListValue: &schemapb.ListValue{
				Values: values,
			},
		},
	}
}

func pbValueByKind(kind sqltypes.Kind, value any) *schemapb.Value {
	switch kind {
	case sqltypes.KindString:
		v, _ := value.(string)
		return &schemapb.Value{
			Kind: &schemapb.Value_StringValue{
				StringValue: v,
			},
		}
	case sqltypes.KindFloat64:
		v, _ := value.(float64)
		return &schemapb.Value{
			Kind: &schemapb.Value_DoubleValue{
				DoubleValue: v,
			},
		}
	case sqltypes.KindFloat32:
		v, _ := value.(float32)
		return &schemapb.Value{
			Kind: &schemapb.Value_FloatValue{
				FloatValue: v,
			},
		}
	case sqltypes.KindInt:
		v, _ := value.(int64)
		return &schemapb.Value{
			Kind: &schemapb.Value_IntValue{
				IntValue: v,
			},
		}
	case sqltypes.KindBool:
		v, _ := value.(bool)
		return &schemapb.Value{
			Kind: &schemapb.Value_BoolValue{
				BoolValue: v,
			},
		}
	case sqltypes.KindTime:
		v, _ := value.(time.Time)
		return &schemapb.Value{
			Kind: &schemapb.Value_TimeValue{
				TimeValue: timestamppb.New(v),
			},
		}
	}

	return nil
}

func (table *Table) writeChunks(group *ChunkGroup, chunkedColumns map[string]struct{}, wtx kv.WTX) {
	if group == nil || len(group.Chunks) == 0 {
		return
	}
	if len(chunkedColumns) > 0 {
		for _, chunk := range group.Chunks {
			if _, ok := chunkedColumns[chunk.ColumnKey]; !ok {
				continue
			}
			key := makeChunkKey(table.Id, chunk)
			wtx.Set(key, chunk.Data)
		}
	} else {
		for _, chunk := range group.Chunks {
			key := makeChunkKey(table.Id, chunk)
			wtx.Set(key, chunk.Data)
		}
	}
}

func makeChunkKey(tableID string, chunk *Chunk) []byte {
	chunkIdBuf := make([]byte, 8)
	seqBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(chunkIdBuf, uint64(chunk.Id))
	binary.BigEndian.PutUint64(seqBuf, uint64(chunk.Seq))

	key := new(bytes.Buffer)
	key.WriteByte(chunkKeyFlag)
	key.WriteString(tableID)
	key.WriteString(chunk.ColumnKey)
	key.Write(chunkIdBuf)
	key.Write(seqBuf)

	return key.Bytes()
}

// ChunkIter is a pull-style iterator used to scan chunked values from FoundationDB.
type ChunkIter struct {
	tx   kv.Txn
	next func() ([]byte, []byte, bool)
	stop func()

	columnKey string
	reverse   bool

	item        *ChunkItem
	pendingItem *ChunkItem
	err         error
}

type ChunkItem struct {
	Id     uint64
	Size   int
	Chunks [][]byte
	Value  []byte
}

func (table *Table) newChunkIter(columnKey string, startPK uint64, reverse bool) (*ChunkIter, error) {
	tx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}

	key := new(bytes.Buffer)
	key.WriteByte(chunkKeyFlag)
	key.WriteString(table.Id)
	key.WriteString(columnKey)
	prefix := key.Bytes()

	var scan utils.Iter2[[]byte, []byte]

	if startPK > 0 {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, startPK)
		start := append(prefix, buf...)
		scan = tx.Scan(prefix, start, reverse)
	} else {
		scan = tx.Scan(prefix, nil, reverse)
	}

	// Convert push-style iterator into pull-style using iter.Pull2
	next, stop := iter.Pull2(scan.Range())

	return &ChunkIter{
		tx:        tx,
		next:      next,
		stop:      stop,
		columnKey: columnKey,
		reverse:   reverse,
	}, nil
}

// Next advances the iterator and prepares the next ChunkItem.
// Each ChunkItem represents a group of chunks with the same chunkId.
func (it *ChunkIter) Next() {
	if it.err != nil {
		return
	}

	var item *ChunkItem
	// If a pendingItem exists, it means the previous iteration
	// encountered a chunk boundary and already started the next item.
	if it.pendingItem != nil {
		item = it.pendingItem
		it.pendingItem = nil
	}

	for {
		key, val, ok := it.next()
		if !ok {
			// No more data from the iterator, handle last item and return.
			if item != nil {
				item.Value = mergeChunks(item.Chunks, item.Size)
				item.Chunks = nil
			}
			it.item = item
			return
		}

		if len(key) != chunkKeyLen {
			continue
		}

		chunkId := binary.BigEndian.Uint64(
			key[chunkKeyPrefixLen-8 : chunkKeyPrefixLen],
		)

		if item == nil {
			item = &ChunkItem{Id: chunkId}
		}

		// If chunkId changes, we reached a chunk boundary
		if chunkId != item.Id {
			pendingItem := &ChunkItem{
				Id:     chunkId,
				Size:   len(val),
				Chunks: [][]byte{val},
			}
			it.pendingItem = pendingItem

			item.Value = mergeChunks(item.Chunks, item.Size)
			item.Chunks = nil
			it.item = item
			return
		}

		item.Size += len(val)
		item.Chunks = append(item.Chunks, val)
	}
}

func (it *ChunkIter) Item() *ChunkItem {
	return it.item
}

func (it *ChunkIter) Error() error {
	return it.err
}

func (it *ChunkIter) Close() {
	if it.stop != nil {
		it.stop()
	}
	if it.tx != nil {
		it.tx.Close()
	}
}

func (table *Table) CreateChunkIters(chunkedColumnIndex map[string]int, startPK uint64, reverse bool) ([]*ChunkIter, error) {
	if len(chunkedColumnIndex) == 0 {
		return nil, nil
	}
	var chunkIters []*ChunkIter
	for key := range chunkedColumnIndex {
		iter, err := table.newChunkIter(key, startPK, reverse)
		if err != nil {
			for _, chunkIter := range chunkIters {
				chunkIter.Close()
			}
			return nil, err
		}
		chunkIters = append(chunkIters, iter)
	}

	for _, chunkIter := range chunkIters {
		chunkIter.Next()
	}

	return chunkIters, nil
}

func (table *Table) ScanRowsColumnChunks(desc protoreflect.MessageDescriptor, rows []*sqltypes.KVRow, chunkIters []*ChunkIter) error {
	if len(chunkIters) == 0 {
		return nil
	}
	for _, row := range rows {
		err := table.LoadRowColumnChunks(desc, row, chunkIters)
		if err != nil {
			return err
		}
	}

	return nil
}

func (table *Table) LoadRowColumnChunks(desc protoreflect.MessageDescriptor, row *sqltypes.KVRow, chunkIters []*ChunkIter) error {
	for _, iter := range chunkIters {
		item := iter.Item()
		if item == nil {
			continue
		}
		pk := uint64(row.PrimaryKey())

		needAdvance := func(itemId, pk uint64) bool {
			if !iter.reverse {
				return itemId < pk
			}
			return itemId > pk
		}

		for item != nil && needAdvance(item.Id, pk) {
			iter.Next()
			item = iter.Item()
		}

		if item != nil && item.Id == pk {
			value, err := decodeChunks(desc, item.Value)
			if err != nil {
				return err
			}
			if value != nil {
				row.SetChunkValue(iter.columnKey, value)
			}

			iter.Next()
		}
	}

	return nil
}

func decodeChunks(desc protoreflect.MessageDescriptor, data []byte) (any, error) {
	value := &schemapb.Value{}
	err := proto.Unmarshal(data, value)
	if err != nil {
		return nil, err
	}

	_, v, err := sqltypes.DecodePbValue(value)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (table *Table) ReadRowsChunks(rows []*sqltypes.KVRow, chunkedColumnIndex map[string]int) error {
	return table.ReadRowsChunksWithTxn(rows, chunkedColumnIndex, nil)
}

// ReadRowsChunksWithTxn borrows a write transaction to see its pending writes.
// Other reads retain the independently opened, per-column snapshots.
func (table *Table) ReadRowsChunksWithTxn(rows []*sqltypes.KVRow, chunkedColumnIndex map[string]int, tx kv.Txn) error {
	if len(chunkedColumnIndex) == 0 || len(rows) == 0 {
		return nil
	}

	desc := table.rowSchema.Messages().ByName("Value")
	if wtx, ok := tx.(kv.WTX); ok {
		// A borrowed WTX must not be used by the per-column goroutines.
		for columnKey := range chunkedColumnIndex {
			if err := table.readRowsColumnChunks(wtx, desc, columnKey, rows); err != nil {
				return err
			}
		}
		return nil
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(chunkedColumnIndex))
	for columnKey := range chunkedColumnIndex {
		wg.Add(1)
		go table.ReadRowsColumnChunks(&wg, desc, columnKey, rows, errCh)
	}
	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
	}

	return nil
}

func (table *Table) ReadRowsColumnChunks(wg *sync.WaitGroup, desc protoreflect.MessageDescriptor, columnKey string, rows []*sqltypes.KVRow, errCh chan error) {
	defer wg.Done()

	tx, err := table.Base.NewReadTx()
	if err != nil {
		errCh <- err
		return
	}
	defer tx.Close()
	if err := table.readRowsColumnChunks(tx, desc, columnKey, rows); err != nil {
		errCh <- err
	}
}

func (table *Table) readRowsColumnChunks(tx kv.Txn, desc protoreflect.MessageDescriptor, columnKey string, rows []*sqltypes.KVRow) error {
	prefixKeys := make([][]byte, 0, len(rows))
	rowIndexes := make([]int, 0, len(rows))
	for i, row := range rows {
		if row == nil {
			continue
		}
		prefixKeys = append(prefixKeys, makeChunkPrefixKey(table.Id, columnKey, row.PKey))
		rowIndexes = append(rowIndexes, i)
	}

	valsList, err := tx.GetPrefixValues(prefixKeys)
	if err != nil {
		return err
	}
	for i, vals := range valsList {
		value, err := readChunks(desc, vals)
		if err != nil {
			return err
		}
		if value != nil {
			rows[rowIndexes[i]].SetChunkValue(columnKey, value)
		}
	}
	return nil
}

func (table *Table) scanChunkLoader(meta *sqltypes.KVRowMeta, startPK uint64, reverse bool, tx kv.Txn) (func([]*sqltypes.KVRow) error, func(), error) {
	if wtx, ok := tx.(kv.WTX); ok {
		// Point-prefix reads see pending batch writes without a second scan cursor.
		return func(rows []*sqltypes.KVRow) error {
			return table.ReadRowsChunksWithTxn(rows, meta.ChunkedColumnIndex, wtx)
		}, func() {}, nil
	}
	iters, err := table.CreateChunkIters(meta.ChunkedColumnIndex, startPK, reverse)
	if err != nil {
		return nil, nil, err
	}
	desc := table.rowSchema.Messages().ByName("Value")
	return func(rows []*sqltypes.KVRow) error {
			return table.ScanRowsColumnChunks(desc, rows, iters)
		}, func() {
			for _, it := range iters {
				it.Close()
			}
		}, nil
}

func readChunks(desc protoreflect.MessageDescriptor, vals [][]byte) (any, error) {
	size := 0

	for _, val := range vals {
		size += len(val)
	}

	if size == 0 {
		return nil, nil
	}

	data := mergeChunks(vals, size)
	value, err := decodeChunks(desc, data)
	if err != nil {
		return nil, err
	}
	return value, nil
}

func mergeChunks(chunks [][]byte, size int) []byte {
	if len(chunks) == 1 {
		return chunks[0]
	}
	data := make([]byte, size)
	offset := 0
	for _, chunk := range chunks {
		copy(data[offset:], chunk)
		offset += len(chunk)
	}

	return data
}

func makeChunkPrefixKey(tableId, columnKey string, pk uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, pk)

	key := new(bytes.Buffer)
	key.WriteByte(chunkKeyFlag)
	key.WriteString(tableId)
	key.WriteString(columnKey)
	key.Write(buf)

	return key.Bytes()
}
