package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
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
	// ChunkSize defines the maximum size of each chunk.
	// Values larger than this threshold will be split into multiple chunks and stored separately.
	ChunkSize         = 1024
	chunkKeyPrefixLen = 1 + 4 + 8
)

type ChunkRefs struct {
	needChunkID bool
	IDs         []int64
}

type ChunkGroup struct {
	// Size is the total size of the original encoded value before splitting.
	Size   int
	Chunks []*Chunk
}

type Chunk struct {
	Id   int64
	Seq  int64
	Data []byte
}

// chunkValueIfNeeded converts a value into a protobuf representation.
// If the value exceeds ChunkSize, it will be stored externally as chunks
// and the returned value will contain a ChunkOrValue message referencing
// the chunk group.
func chunkValueIfNeeded(schema *RowSchema, needCompress bool, value any, group *ChunkGroup) (protoreflect.Value, error) {
	switch x := value.(type) {
	case string:
		return chunkStringIfNeeded(schema, needCompress, x, group)
	case *sqltypes.SQLSlice:
		if x.ElmtKind != sqltypes.KindString && x.ElmtKind != sqltypes.KindFloat64 &&
			x.ElmtKind != sqltypes.KindInt && x.ElmtKind != sqltypes.KindTime &&
			x.ElmtKind != sqltypes.KindBool && x.ElmtKind != sqltypes.KindFloat32 {
			return protoreflect.Value{}, fmt.Errorf("unsupported elment kind %v", x.ElmtKind)
		}

		return chunkListIfNeeded(schema, x, group)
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

func chunkStringIfNeeded(schema *RowSchema, needCompress bool, value string, group *ChunkGroup) (protoreflect.Value, error) {
	chunkOrValueDesc := schema.Messages().ByName("ChunkOrValue")
	chunkOrValueMessage := dynamicpb.NewMessage(chunkOrValueDesc)

	if len(value) > ChunkSize {
		pkCache := schema.table.chunkPKCache
		pk, err := pkCache.getPrimaryKey()
		if err != nil {
			return protoreflect.Value{}, err
		}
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
				Id:   chunkId,
				Seq:  int64(i),
				Data: v[start:end],
			}
		}
		group.Chunks = append(group.Chunks, chunks...)
		group.Size += len(v)
		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("chunk_id"), protoreflect.ValueOfInt64(chunkId))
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

// encodeString serializes a string into a Value protobuf message.
func encodeStringMessage(messages protoreflect.MessageDescriptors, needCompress bool, value string) (*dynamicpb.Message, error) {
	valueDesc := messages.ByName("Value")
	valueMessage := dynamicpb.NewMessage(valueDesc)

	if needCompress {
		compressed, err := zstd.CompressLevel(nil, []byte(value), 3)
		if err != nil {
			return nil, err
		}
		valueMessage.Set(valueDesc.Fields().ByName("compressed"), protoreflect.ValueOfBytes(compressed))
	} else {
		valueMessage.Set(valueDesc.Fields().ByName("string_value"), protoreflect.ValueOfString(value))
	}

	return valueMessage, nil
}

func chunkListIfNeeded(schema *RowSchema, slice *sqltypes.SQLSlice, group *ChunkGroup) (protoreflect.Value, error) {
	chunkOrValueDesc := schema.Messages().ByName("ChunkOrValue")
	chunkOrValueMessage := dynamicpb.NewMessage(chunkOrValueDesc)

	listMessage := encodeListMessage(schema.Messages(), slice)

	if sizeOfSlice(slice) > ChunkSize {
		pkCache := schema.table.chunkPKCache
		pk, err := pkCache.getPrimaryKey()
		if err != nil {
			return protoreflect.Value{}, err
		}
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
				Id:   chunkId,
				Seq:  int64(i),
				Data: v[start:end],
			}
		}
		group.Chunks = append(group.Chunks, chunks...)
		group.Size += len(v)
		chunkOrValueMessage.Set(chunkOrValueDesc.Fields().ByName("chunk_id"), protoreflect.ValueOfInt64(chunkId))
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
	key.Write(chunkIdBuf)
	key.Write(seqBuf)

	return key.Bytes()
}

// FetchChunk loads all chunks belonging to the given chunkId, reconstructs
// the original byte sequence and returns it together with the Value descriptor.
//
// If refs is provided, the chunkId will be recorded so the caller can track
// all chunk references accessed during row decoding.
func (table *Table) FetchChunk(chunkId int64, aux any) ([]byte, protoreflect.MessageDescriptor, error) {
	refs, _ := aux.(*ChunkRefs)
	if refs != nil && refs.needChunkID {
		refs.IDs = append(refs.IDs, chunkId)
	}

	rtx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, nil, err
	}
	defer rtx.Close()

	var chunks []*Chunk
	it := table.scanChunks(chunkId, rtx)
	for chunk := range it.Range() {
		chunks = append(chunks, chunk)
	}
	if it.Error() != nil {
		return nil, nil, fmt.Errorf("failed to scan chunks in table %v: %w", table.Id, it.Error())
	}
	if len(chunks) == 0 {
		return nil, nil, fmt.Errorf("failed to get chunks in table %v", table.Id)
	}

	sort.Slice(chunks, func(i, j int) bool {
		return chunks[i].Seq < chunks[j].Seq
	})

	totalSize := 0
	for _, chunk := range chunks {
		totalSize += len(chunk.Data)
	}
	data := make([]byte, totalSize)

	offset := 0
	for _, chunk := range chunks {
		copy(data[offset:], chunk.Data)
		offset += len(chunk.Data)
	}

	desc := table.rowSchema.Messages().ByName("Value")
	return data, desc, nil
}

// scanChunks scans all chunks belonging to a specific chunkId.
func (table *Table) scanChunks(chunkId int64, tx fkv.Txn) *utils.Iter[*Chunk] {
	return utils.NewIter(func(yield func(*Chunk) bool) error {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, uint64(chunkId))
		key := new(bytes.Buffer)
		key.WriteByte(chunkKeyFlag)
		key.WriteString(table.Id)
		key.Write(buf)
		it := tx.Scan(key.Bytes(), nil, false)
		for key, val := range it.Range() {
			seq := binary.BigEndian.Uint64(key[chunkKeyPrefixLen:])
			chunk := &Chunk{
				Id:   chunkId,
				Seq:  int64(seq),
				Data: val,
			}
			if !yield(chunk) {
				return nil
			}
		}
		if it.Error() != nil {
			return fmt.Errorf("failed to scan: %w", it.Error())
		}
		return nil
	})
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
