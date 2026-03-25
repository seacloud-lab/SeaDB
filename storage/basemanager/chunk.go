package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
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

	if sizeOfSlice(slice) > ChunkThreshold {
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

func (table *Table) writeChunks(group *ChunkGroup, wtx *fkv.WTX) {
	if group == nil || len(group.Chunks) == 0 {
		return
	}
	for _, chunk := range group.Chunks {
		key := makeChunkKey(table.Id, chunk)
		wtx.Set(key, chunk.Data)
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

func sizeOfSlice(slice *sqltypes.SQLSlice) int {
	if slice == nil {
		return 0
	}
	if len(slice.Elements) == 0 {
		return 0
	}
	switch slice.ElmtKind {
	case sqltypes.KindString:
		size := 0
		for _, e := range slice.Elements {
			v, _ := e.(string)
			size += len(v)
		}
		return size
	case sqltypes.KindFloat64:
		return len(slice.Elements) * 8
	case sqltypes.KindFloat32:
		return len(slice.Elements) * 4
	case sqltypes.KindInt:
		return len(slice.Elements) * 8
	case sqltypes.KindBool:
		return len(slice.Elements) * 1
	case sqltypes.KindTime:
		return len(slice.Elements) * 12
	default:
		return 0
	}
}

type ChunkIter struct {
	tx      fkv.Txn
	iter    *utils.Iter2[[]byte, []byte]
	reverse bool

	items chan *ChunkItem
	item  *ChunkItem
	done  chan struct{}

	err error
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
	it := new(ChunkIter)
	it.tx = tx
	it.reverse = reverse
	it.items = make(chan *ChunkItem, 100)
	it.done = make(chan struct{})

	key := new(bytes.Buffer)
	key.WriteByte(chunkKeyFlag)
	key.WriteString(table.Id)
	key.WriteString(columnKey)
	prefix := key.Bytes()
	if startPK > 0 {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, startPK)
		start := append(prefix, buf...)
		it.iter = tx.Scan(prefix, start, reverse)
	} else {
		it.iter = tx.Scan(prefix, nil, reverse)
	}

	return it, nil
}

func (it ChunkIter) Start() {
	defer close(it.items)

	var lastChunkId uint64
	var item *ChunkItem
	for key, val := range it.iter.Range() {
		if len(key) != chunkKeyLen {
			continue
		}

		chunkId := binary.BigEndian.Uint64(key[chunkKeyPrefixLen-8 : chunkKeyPrefixLen])
		if item == nil {
			lastChunkId = chunkId
			item = new(ChunkItem)
			item.Id = chunkId
		}

		if chunkId != lastChunkId {
			select {
			case it.items <- item:
			case <-it.done:
				return
			}
			lastChunkId = chunkId
			item = new(ChunkItem)
			item.Id = chunkId
		}

		item.Size += len(val)
		item.Chunks = append(item.Chunks, val)
	}

	if item != nil {
		select {
		case it.items <- item:
		case <-it.done:
			return
		}
	}

	if it.iter.Error() != nil {
		it.err = it.iter.Error()
	}
}

func (it *ChunkIter) Next() {
	if it.err != nil {
		return
	}

	item, ok := <-it.items
	if !ok {
		it.item = nil
		return
	}
	item.Value = mergeChunks(item.Chunks, item.Size)
	item.Chunks = nil
	it.item = item
}

func (it *ChunkIter) Item() *ChunkItem {
	return it.item
}

func (it *ChunkIter) Error() error {
	return it.err
}

func (it *ChunkIter) Close() {
	close(it.done)
	it.tx.Close()
}

func (table *Table) ScanColumnChunks(chunkedColumnIndex map[string]int, startPK uint64, reverse bool) (map[string]*ChunkIter, error) {
	if len(chunkedColumnIndex) == 0 {
		return nil, nil
	}
	chunkItersByKey := make(map[string]*ChunkIter)
	for key := range chunkedColumnIndex {
		iter, err := table.newChunkIter(key, startPK, reverse)
		if err != nil {
			for _, chunkIter := range chunkItersByKey {
				chunkIter.Close()
			}
			return nil, err
		}
		chunkItersByKey[key] = iter
	}

	for _, chunkIter := range chunkItersByKey {
		go chunkIter.Start()
		chunkIter.Next()
	}

	return chunkItersByKey, nil
}

func (table *Table) LoadRowsColumnChunks(desc protoreflect.MessageDescriptor, rows []*sqltypes.KVRow, chunkItersByKey map[string]*ChunkIter) error {
	if chunkItersByKey == nil {
		return nil
	}
	for _, row := range rows {
		err := table.LoadRowColumnChunks(desc, row, chunkItersByKey)
		if err != nil {
			return err
		}
	}

	return nil
}

func (table *Table) LoadRowColumnChunks(desc protoreflect.MessageDescriptor, row *sqltypes.KVRow, chunkItersByKey map[string]*ChunkIter) error {
	for columnKey, iter := range chunkItersByKey {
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
				row.SetChunkValue(columnKey, value)
			}

			iter.Next()
		}
	}

	return nil
}

func decodeChunks(desc protoreflect.MessageDescriptor, data []byte) (any, error) {
	chunkMsg := dynamicpb.NewMessage(desc)
	err := proto.Unmarshal(data, chunkMsg)
	if err != nil {
		return nil, err
	}

	_, value := sqltypes.PbMessageToRowValue(chunkMsg, nil)
	return value, nil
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

	tx, err := table.Base.NewReadTx()
	if err != nil {
		errCh <- err
		return
	}
	defer tx.Close()

	for _, row := range rows {
		prefix := makeChunkPrefixKey(table.Id, columnKey, uint64(row.PrimaryKey()))
		value, err := loadChunks(desc, prefix, tx)
		if err != nil {
			errCh <- err
			return
		}
		if value != nil {
			row.SetChunkValue(columnKey, value)
		}
	}
}

func loadChunks(desc protoreflect.MessageDescriptor, prefix []byte, tx fkv.Txn) (any, error) {
	it := tx.Scan(prefix, nil, false)

	var chunks [][]byte
	size := 0

	for _, val := range it.Range() {
		chunks = append(chunks, val)
		size += len(val)
	}
	if it.Error() != nil {
		return nil, it.Error()
	}

	if size == 0 {
		return nil, nil
	}

	data := mergeChunks(chunks, size)
	value, err := decodeChunks(desc, data)
	if err != nil {
		fmt.Println(string(prefix), data, size)
		return nil, err
	}
	return value, nil
}

func mergeChunks(chunks [][]byte, size int) []byte {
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
