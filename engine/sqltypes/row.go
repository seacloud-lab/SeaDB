package sqltypes

import (
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	typeKVRow    = 0x00
	typeJointRow = 0x01
)

var (
	emptyBsonRow, _ = bson.Marshal(make(map[string]interface{}))
)

// SQLRow defines the interface used in SQL execution.
type SQLRow interface {
	Get(key string) interface{}
	Set(key string, val interface{})
	Exist(key string) bool
	PrimaryKey() int64
	Size() int
}

// document is an alias for map[string]interface{}, it should not be confused
// with the Row struct, which implements the SQLRow interface.
type document map[string]interface{}

type syncmap struct {
	sync.Map
}

func (doc *document) UnmarshalBSON(data []byte) error {
	if data == nil {
		return nil
	}
	var item map[string]interface{}
	err := bson.UnmarshalWithRegistry(DefaultBSONRegistry, data, &item)
	if err != nil {
		return fmt.Errorf("failed to unmarshal document: %w", err)
	}
	for key, val := range item {
		item[key] = fixUnmarshalledValue(key, val)
	}
	*doc = item
	return nil
}

func (v *syncmap) MarshalBSON() ([]byte, error) {
	doc := make(map[string]interface{})
	v.Range(func(key, val interface{}) bool {
		k, _ := key.(string)
		doc[k] = val
		return true
	})
	return bson.MarshalWithRegistry(DefaultBSONRegistry, doc)
}

func (v *syncmap) UnmarshalBSON(data []byte) error {
	var item map[string]interface{}
	err := bson.UnmarshalWithRegistry(DefaultBSONRegistry, data, &item)
	if err != nil {
		return fmt.Errorf("failed to unmarshal document: %w", err)
	}
	for key, val := range item {
		val = fixUnmarshalledValue(key, val)
		v.Store(key, val)
	}

	return nil
}

// KVRow is a SQLRow implementation that stores data from the KV storage.
// It is designed to avoid full decoding of the bson.Raw data.
// JoinCache is only used for join statement.
// When KVRow is used for join, KVRow may be shared by more than one operator,
// we should use sync.Map to handle concurrent writes to the cache.
type KVRow struct {
	Raw        []byte                         `bson:"data"`
	PKey       uint64                         `bson:"pkey"`
	Cache      document                       `bson:"cache"`
	JoinCache  syncmap                        `bson:"joincache"`
	ForJoin    bool                           `bson:"forjoin"`
	Descriptor protoreflect.MessageDescriptor `bson:"-"`
	message    *dynamicpb.Message
}

func NewKVRow(descriptor protoreflect.MessageDescriptor, pkey uint64, raw []byte, forJoin bool) *KVRow {
	// We use empty bson row instead of nil for performance reasons:
	// (bson.Raw).LookupErr() function would generate a stack trace if nil is
	// passed, which is quite expensive.
	if raw == nil {
		raw = emptyBsonRow
	}

	if forJoin {
		return &KVRow{
			Raw:        raw,
			PKey:       pkey,
			ForJoin:    true,
			Descriptor: descriptor,
		}

	}

	return &KVRow{
		Raw:        raw,
		PKey:       pkey,
		Cache:      make(document),
		ForJoin:    false,
		Descriptor: descriptor,
	}
}

func (row *KVRow) Get(key string) interface{} {
	if row.ForJoin {
		value, ok := row.JoinCache.Load(key)
		if ok {
			return value
		}
	} else {
		value, ok := row.Cache[key]
		if ok {
			return value
		}
	}

	if row.Descriptor == nil {
		return nil
	}
	if row.message == nil {
		message := dynamicpb.NewMessage(row.Descriptor)
		err := proto.Unmarshal(row.Raw, message)
		if err != nil {
			return nil
		}
		row.message = message
	}

	fieldName := protoreflect.Name("_" + key)
	fieldDesc := row.Descriptor.Fields().ByName(fieldName)
	if fieldDesc == nil {
		return nil
	}

	var v any
	if row.message.Has(fieldDesc) {
		reflectValue := row.message.Get(fieldDesc)
		v = PbValueToRowValue(fieldDesc, reflectValue)
	}

	if row.ForJoin {
		row.JoinCache.Store(key, v)
	} else {
		row.Cache[key] = v
	}
	return v
}

func PbValueToRowValue(fieldDesc protoreflect.FieldDescriptor, value protoreflect.Value) any {
	switch fieldDesc.Kind() {
	case protoreflect.StringKind:
		if fieldDesc.IsList() {
			slice := NewSQLSlice(KindString)
			list := value.List()
			for i := 0; i < list.Len(); i++ {
				slice.Elements = append(slice.Elements, list.Get(i).String())
			}
			return slice
		}
		return value.String()
	case protoreflect.DoubleKind:
		return value.Float()
	case protoreflect.Int64Kind:
		return value.Int()
	case protoreflect.BoolKind:
		return value.Bool()
	case protoreflect.MessageKind:
		message := value.Message()
		seconds := message.Get(message.Descriptor().Fields().ByName("seconds")).Int()
		nanos := message.Get(message.Descriptor().Fields().ByName("nanos")).Int()
		return time.Unix(seconds, nanos).Local()
	}

	return nil
}

func (row *KVRow) Set(key string, val interface{}) {
	if row.ForJoin {
		row.JoinCache.Store(key, val)
	} else {
		row.Cache[key] = val
	}
}

func (row *KVRow) Exist(key string) bool {
	if row.ForJoin {
		_, ok := row.JoinCache.Load(key)
		if ok {
			return true
		}
	} else {
		_, ok := row.Cache[key]
		if ok {
			return true
		}

	}

	if row.message == nil {
		message := dynamicpb.NewMessage(row.Descriptor)
		err := proto.Unmarshal(row.Raw, message)
		if err != nil {
			return false
		}
		row.message = message
	}

	fieldName := protoreflect.Name("_" + key)
	fieldDesc := row.Descriptor.Fields().ByName(fieldName)
	if fieldDesc == nil {
		return false
	}

	return row.message.Has(fieldDesc)
}

func (row *KVRow) PrimaryKey() int64 {
	return int64(row.PKey)
}

func (row *KVRow) Size() int {
	var size int

	size += len(row.Raw)
	size += sizeOfPKey

	if row.ForJoin {
		row.JoinCache.Range(func(key, val interface{}) bool {
			size += SizeOf(key)
			size += SizeOf(val)
			return true
		})
	} else {
		for key, val := range row.Cache {
			size += SizeOf(key)
			size += SizeOf(val)
		}
	}

	return size
}

func (row *KVRow) FillDescriptors(descriptors map[int]protoreflect.MessageDescriptor) {
	if _, ok := descriptors[-1]; !ok {
		descriptors[-1] = row.Descriptor
	}
}

// DocRow is used to encapsulate Row and then encode it as BSON.
type DocRow struct {
	Cache document `bson:"cache"`
}

func NewDocRow(data Row) *DocRow {
	return &DocRow{
		Cache: document(data),
	}
}

func (row DocRow) Get(key string) any {
	return row.Cache[key]
}

func (row DocRow) Set(key string, val any) {
	row.Cache[key] = val
}

func (row DocRow) Exist(key string) bool {
	_, ok := row.Cache[key]
	return ok
}

func (row DocRow) Size() int {
	var size int
	for key, val := range row.Cache {
		size += SizeOf(key)
		size += SizeOf(val)
	}
	return size
}

func (row DocRow) PrimaryKey() int64 {
	return -1
}

func (row DocRow) Delete(key string) {
	delete(row.Cache, key)
}

// Row is the simplest implementation of SQLRow.
type Row map[string]interface{}

func (row Row) Get(key string) interface{} {
	return row[key]
}

func (row Row) Set(key string, val interface{}) {
	row[key] = val
}

func (row Row) Exist(key string) bool {
	_, ok := row[key]
	return ok
}

func (row Row) Size() int {
	var size int
	for key, val := range row {
		size += SizeOf(key)
		size += SizeOf(val)
	}
	return size
}

func (row Row) PrimaryKey() int64 {
	return -1
}

func (row Row) Delete(key string) {
	delete(row, key)
}

// JointRow is a SQLRow implementation that stores data from multiple tables.
type JointRow struct {
	// children is a map from table index to rows from multiple tables.
	// The SQLRow can be Row, KVRow. And it shall NOT be modified.
	children map[int]SQLRow
	Cache    document
}

func NewJointRow() *JointRow {
	return &JointRow{
		Cache:    make(document),
		children: make(map[int]SQLRow),
	}
}

func (row *JointRow) Get(key string) interface{} {
	return row.Cache[key]
}

func (row *JointRow) Set(key string, val interface{}) {
	row.Cache[key] = val
}

func (row *JointRow) Sets(key string, val interface{}) {
	row.Cache[key] = val
}

func (row *JointRow) Exist(key string) bool {
	_, ok := row.Cache[key]
	return ok
}

func (row *JointRow) Gets(index int, column string) interface{} {
	child := row.children[index]
	if child == nil {
		return nil
	}
	return child.Get(column)
}

func (row *JointRow) GetChild(index int) SQLRow {
	return row.children[index]
}

func (row *JointRow) AddChild(index int, child SQLRow) {
	row.children[index] = child
}

func (row *JointRow) AddChildren(r *JointRow) {
	for index, child := range r.children {
		row.AddChild(index, child)
	}
}

func (row *JointRow) PrimaryKey() int64 {
	return -1
}

func (row *JointRow) Size() int {
	var size int

	for _, child := range row.children {
		size += child.Size()
	}

	for key, val := range row.Cache {
		size += SizeOf(key)
		size += SizeOf(val)
	}

	return size
}

func (row *JointRow) Clone() *JointRow {
	newRow := new(JointRow)

	newRow.children = make(map[int]SQLRow)
	for index, child := range row.children {
		newRow.children[index] = child
	}

	newRow.Cache = make(document, len(row.Cache))
	for k, v := range row.Cache {
		newRow.Cache[k] = v
	}

	return newRow
}

func (row *JointRow) FillDescriptors(descriptors map[int]protoreflect.MessageDescriptor) {
	for i, child := range row.children {
		kvRow, ok := child.(*KVRow)
		if !ok {
			continue
		}
		if _, ok := descriptors[i]; !ok {
			descriptors[i] = kvRow.Descriptor
		}
	}
}

// Marshaling/Unmarshaling a SQLRow have following considerations:
//  1. JointRow and SQLSlice will be handled manually, because they contain
//     interface fields.
//  2. Row, KVRow will be serialized to BSON in a format that can be
//     deserialized into a KVRow, which saves the effort of recording the row
//     types.
//  3. The mapping from tableId to MessageDescriptor need to be stored in memory.
//     During unmarshaling, each KVRow is populated with the MessageDescriptor based on the tableId.
func MarshalSQLRow(buf []byte, row SQLRow) ([]byte, error) {
	if literalRow, ok := row.(Row); ok {
		buf = protowire.AppendVarint(buf, typeKVRow)
		docRow := NewDocRow(literalRow)
		return bson.MarshalAppendWithRegistry(DefaultBSONRegistry, buf, docRow)
	}

	jointRow, ok := row.(*JointRow)
	if !ok {
		buf = protowire.AppendVarint(buf, typeKVRow)
		return bson.MarshalAppendWithRegistry(DefaultBSONRegistry, buf, row)
	}

	buf = protowire.AppendVarint(buf, typeJointRow)

	buf = protowire.AppendVarint(buf, uint64(len(jointRow.children)))
	for index, child := range jointRow.children {
		if literalRow, ok := child.(Row); ok {
			child = NewDocRow(literalRow)
		}
		chunk, err := bson.MarshalWithRegistry(DefaultBSONRegistry, child)
		if err != nil {
			return nil, err
		}

		buf = protowire.AppendVarint(buf, uint64(index))
		buf = protowire.AppendBytes(buf, chunk)
	}

	chunk, err := bson.MarshalWithRegistry(DefaultBSONRegistry, jointRow.Cache)
	if err != nil {
		return nil, err
	}
	buf = protowire.AppendBytes(buf, chunk)

	return buf, nil
}

func UnmarshalSQLRow(descriptors map[int]protoreflect.MessageDescriptor, data []byte) (SQLRow, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	} else if data[0] == typeKVRow {
		row := new(KVRow)
		err := bson.UnmarshalWithRegistry(DefaultBSONRegistry, data[1:], row)
		row.Descriptor = descriptors[-1]
		return row, err
	}
	data = data[1:]

	row := new(JointRow)

	size, offset := protowire.ConsumeVarint(data)
	if offset < 0 {
		return nil, fmt.Errorf("failed to consume varint")
	}
	data = data[offset:]

	row.children = make(map[int]SQLRow)
	for i := 0; i < int(size); i++ {
		index, offset := protowire.ConsumeVarint(data)
		if offset < 0 {
			return nil, fmt.Errorf("failed to consume string")
		}
		data = data[offset:]

		chunk, offset := protowire.ConsumeBytes(data)
		if offset < 0 {
			return nil, fmt.Errorf("failed to consume bytes")
		}
		data = data[offset:]

		child := new(KVRow)
		err := bson.UnmarshalWithRegistry(DefaultBSONRegistry, chunk, child)
		if err != nil {
			return nil, err
		}
		child.Descriptor = descriptors[int(index)]
		row.children[int(index)] = child
	}

	chunk, offset := protowire.ConsumeBytes(data)
	if offset < 0 {
		return nil, fmt.Errorf("failed to consume bytes")
	}

	err := bson.UnmarshalWithRegistry(DefaultBSONRegistry, chunk, &row.Cache)
	if err != nil {
		return nil, err
	}

	return row, nil
}

func fixUnmarshalledValue(key string, val interface{}) interface{} {
	switch x := val.(type) {
	case time.Time:
		return x.Local()
	case []interface{}:
		if len(x) == 0 {
			return &SQLSlice{}
		} else if _, ok := x[0].(string); ok {
			return &SQLSlice{
				ElmtKind: KindString,
				Elements: x,
			}
		} else {
			return &SQLSlice{
				ElmtKind: KindOther,
				Elements: x,
			}
		}
	// When marshaling intermediate data by sort, group, join op, SQLSlice and sqltypes.Time will be marshaled as map.
	case map[string]interface{}:
		return fixUnmarshalledMaps(x)
	default:
		return val
	}
}

func fixUnmarshalledMaps(value map[string]interface{}) interface{} {
	time, ok2 := value["time"].(time.Time)
	fmtStr, ok1 := value["formatstr"].(string)
	// this is a sqltypes.Time
	if ok1 && ok2 {
		return Time{
			Time:      time.Local(),
			FormatStr: fmtStr,
		}
	}
	if _, ok := value["elmtkind"]; !ok {
		return value
	}

	elmtKind, _ := value["elmtkind"].(int32)
	slice := NewSQLSlice(Kind(elmtKind))

	displayValKind, _ := value["displayvalkind"].(int32)
	slice.DisplayValKind = Kind(displayValKind)

	elements, _ := value["elements"].([]interface{})
	for _, ele := range elements {
		if v, ok := ele.(map[string]interface{}); ok {
			ele = fixUnmarshalledLinkedRow(v)
		}
		slice.Elements = append(slice.Elements, ele)
	}

	return slice
}

func fixUnmarshalledLinkedRow(value map[string]interface{}) interface{} {
	if _, ok := value["displayvalue"]; !ok {
		return value
	}

	linkedRow := new(LinkedRow)

	linkedRow.RowID, _ = value["rowid"].(string)
	linkedRow.Ctime, _ = value["ctime"].(int64)

	displayValue := value["displayvalue"]
	if d, ok := displayValue.(map[string]interface{}); ok {
		displayValue = fixUnmarshalledMaps(d)
	}
	linkedRow.DisplayValue = displayValue

	return linkedRow
}
