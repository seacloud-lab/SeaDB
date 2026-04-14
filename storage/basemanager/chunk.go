package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager/chunkpb"
	"github.com/seafileltd/sea-db/storage/fkv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/DataDog/zstd"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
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
func chunkValueIfNeeded(schema *RowSchema, pk uint64, columnKey string, needCompress bool, value any, group *ChunkGroup) (protoreflect.Value, error) {
	switch x := value.(type) {
	case string:
		return chunkStringIfNeeded(schema, pk, columnKey, needCompress, x, group)
	case *sqltypes.SQLSlice:
		if x.ElmtKind != sqltypes.KindString && x.ElmtKind != sqltypes.KindFloat64 &&
			x.ElmtKind != sqltypes.KindInt && x.ElmtKind != sqltypes.KindTime &&
			x.ElmtKind != sqltypes.KindBool && x.ElmtKind != sqltypes.KindFloat32 {
			return protoreflect.Value{}, fmt.Errorf("unsupported elment kind %v", x.ElmtKind)
		}

		return chunkListIfNeeded(schema, pk, columnKey, x, group)
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported value type")
	}
}

func chunkStringIfNeeded(schema *RowSchema, pk uint64, columnKey string, needCompress bool, value string, group *ChunkGroup) (protoreflect.Value, error) {
	chunkOrValueDesc := schema.Messages().ByName("ChunkOrValue")
	chunkOrValueMessage := dynamicpb.NewMessage(chunkOrValueDesc)

	if len(value) > ChunkThreshold {
		chunkId := int64(pk)

		valueMessage, err := encodeStringMessage(schema.Messages(), needCompress, value)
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
		chunkMessage := encodeChunkMessage(schema.Messages(), chunkId, columnKey)
		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("inline_chunk"), protoreflect.ValueOfMessage(chunkMessage))
		return protoreflect.ValueOfMessage(chunkOrValueMessage), nil
	} else {
		valueMessage, err := encodeStringMessage(schema.Messages(), needCompress, value)
		if err != nil {
			return protoreflect.Value{}, err
		}

		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("inline_value"), protoreflect.ValueOfMessage(valueMessage))
		return protoreflect.ValueOfMessage(chunkOrValueMessage), nil
	}
}

func encodeChunkMessage(messages protoreflect.MessageDescriptors, chunkId int64, columnKey string) *dynamicpb.Message {
	chunkDesc := messages.ByName("Chunk")
	chunkMessage := dynamicpb.NewMessage(chunkDesc)

	chunkMessage.Set(chunkDesc.Fields().ByName("chunk_id"), protoreflect.ValueOfInt64(chunkId))
	chunkMessage.Set(chunkDesc.Fields().ByName("column_key"), protoreflect.ValueOfString(columnKey))

	return chunkMessage
}

// encodeString serializes a string into a Value protobuf message.
func encodeStringMessage(messages protoreflect.MessageDescriptors, needCompress bool, value string) (*dynamicpb.Message, error) {
	valueDesc := messages.ByName("Value")
	valueMessage := dynamicpb.NewMessage(valueDesc)

	if needCompress {
		compressed, err := zstd.CompressLevel(nil, []byte(value), 3)
		if err != nil {
			return nil, err
		}
		compressedDesc := messages.ByName("Compressed")
		compressedMessage := dynamicpb.NewMessage(compressedDesc)
		compressedMessage.Set(compressedDesc.Fields().ByName("text"), protoreflect.ValueOfBytes(compressed))
		valueMessage.Set(valueDesc.Fields().ByName("compressed"), protoreflect.ValueOfMessage(compressedMessage))
	} else {
		valueMessage.Set(valueDesc.Fields().ByName("string_value"), protoreflect.ValueOfString(value))
	}

	return valueMessage, nil
}

func chunkListIfNeeded(schema *RowSchema, pk uint64, columnKey string, slice *sqltypes.SQLSlice, group *ChunkGroup) (protoreflect.Value, error) {
	chunkOrValueDesc := schema.Messages().ByName("ChunkOrValue")
	chunkOrValueMessage := dynamicpb.NewMessage(chunkOrValueDesc)

	listMessage := encodeListMessage(schema.Messages(), slice)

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
		chunkMessage := encodeChunkMessage(schema.Messages(), chunkId, columnKey)
		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("inline_chunk"), protoreflect.ValueOfMessage(chunkMessage))
		return protoreflect.ValueOfMessage(chunkOrValueMessage), nil
	} else {
		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("inline_value"), protoreflect.ValueOfMessage(listMessage))
		return protoreflect.ValueOfMessage(chunkOrValueMessage), nil
	}
}

func encodeListMessage(messages protoreflect.MessageDescriptors, slice *sqltypes.SQLSlice) *dynamicpb.Message {
	valueDesc := messages.ByName("Value")
	valueMessage := dynamicpb.NewMessage(valueDesc)

	listValueDesc := messages.ByName("ListValue")
	listValueMsg := dynamicpb.NewMessage(listValueDesc)
	field := listValueDesc.Fields().ByName("values")
	list := listValueMsg.Mutable(field).List()

	for _, e := range slice.Elements {
		pbe := pbValueByKind(slice.ElmtKind, valueDesc, e)
		list.Append(pbe)
	}

	valueMessage.Set(valueDesc.Fields().ByName("list_value"), protoreflect.ValueOfMessage(listValueMsg))

	return valueMessage
}

func pbValueByKind(kind sqltypes.Kind, desc protoreflect.MessageDescriptor, value any) protoreflect.Value {
	switch kind {
	case sqltypes.KindString:
		v, _ := value.(string)
		field := desc.Fields().ByName("string_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfString(v))
		return protoreflect.ValueOfMessage(msg)
	case sqltypes.KindFloat64:
		v, _ := value.(float64)
		field := desc.Fields().ByName("double_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfFloat64(v))
		return protoreflect.ValueOfMessage(msg)
	case sqltypes.KindFloat32:
		v, _ := value.(float32)
		field := desc.Fields().ByName("float_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfFloat32(v))
		return protoreflect.ValueOfMessage(msg)
	case sqltypes.KindInt:
		v, _ := value.(int64)
		field := desc.Fields().ByName("int_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfInt64(v))
		return protoreflect.ValueOfMessage(msg)
	case sqltypes.KindBool:
		v, _ := value.(bool)
		field := desc.Fields().ByName("bool_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfBool(v))
		return protoreflect.ValueOfMessage(msg)
	case sqltypes.KindTime:
		v, _ := value.(time.Time)
		t := timestamppb.New(v)
		field := desc.Fields().ByName("time_value")
		msg := dynamicpb.NewMessage(desc)
		msg.Set(field, protoreflect.ValueOfMessage(t.ProtoReflect()))
		return protoreflect.ValueOfMessage(msg)
	default:
		return protoreflect.Value{}
	}
}

func (table *Table) writeChunks(group *ChunkGroup, chunkedColumns map[string]struct{}, wtx *fkv.WTX) {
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
	tx   fkv.Txn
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

	var scan *utils.Iter2[[]byte, []byte]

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
	value := &chunkpb.Value{}
	err := proto.Unmarshal(data, value)
	if err != nil {
		return nil, err
	}

	_, v, err := decodePBValue(value)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func decodePBValue(v *chunkpb.Value) (sqltypes.Kind, any, error) {
	switch x := v.Kind.(type) {
	case *chunkpb.Value_StringValue:
		return sqltypes.KindString, x.StringValue, nil
	case *chunkpb.Value_IntValue:
		return sqltypes.KindInt, x.IntValue, nil
	case *chunkpb.Value_FloatValue:
		return sqltypes.KindFloat32, x.FloatValue, nil
	case *chunkpb.Value_DoubleValue:
		return sqltypes.KindFloat64, x.DoubleValue, nil
	case *chunkpb.Value_BoolValue:
		return sqltypes.KindBool, x.BoolValue, nil
	case *chunkpb.Value_TimeValue:
		if x.TimeValue == nil {
			return sqltypes.KindError, nil, fmt.Errorf("invalid time value")
		}
		return sqltypes.KindTime, x.TimeValue.AsTime(), nil
	case *chunkpb.Value_Compressed:
		data, err := zstd.Decompress(nil, x.Compressed.Text)
		if err != nil {
			return sqltypes.KindError, nil, err
		}
		return sqltypes.KindString, string(data), nil
	case *chunkpb.Value_ListValue:
		if x.ListValue == nil {
			return sqltypes.KindSlice, nil, nil
		}

		kind := sqltypes.KindDefault
		elements := make([]any, len(x.ListValue.Values))
		for i, e := range x.ListValue.Values {
			k, v, err := decodePBValue(e)
			if err != nil {
				return sqltypes.KindError, nil, err
			}
			if i == 0 {
				kind = k
			}
			elements[i] = v
		}
		slice := sqltypes.NewSQLSlice(kind)
		slice.Elements = elements
		return sqltypes.KindSlice, slice, nil
	}

	return sqltypes.KindError, nil, fmt.Errorf("unknown value kind %v", v.Kind)
}

func (table *Table) ReadRowsChunks(rows []*sqltypes.KVRow, chunkedColumnIndex map[string]int) error {
	if len(chunkedColumnIndex) == 0 {
		return nil
	}

	desc := table.rowSchema.Messages().ByName("Value")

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

	prefixKeys := make([][]byte, 0, len(rows))
	rowIndexes := make([]int, 0, len(rows))

	for i, row := range rows {
		if row == nil {
			continue
		}
		prefix := makeChunkPrefixKey(table.Id, columnKey, uint64(row.PrimaryKey()))
		prefixKeys = append(prefixKeys, prefix)
		rowIndexes = append(rowIndexes, i)
	}

	tx, err := table.Base.NewReadTx()
	if err != nil {
		errCh <- err
		return
	}
	defer tx.Close()

	valsList, err := tx.GetRangeValues(prefixKeys)
	if err != nil {
		errCh <- err
		return
	}

	for i, vals := range valsList {
		value, err := readChunks(desc, vals)
		if err != nil {
			errCh <- err
			return
		}
		if value != nil {
			rows[rowIndexes[i]].SetChunkValue(columnKey, value)
		}
	}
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
