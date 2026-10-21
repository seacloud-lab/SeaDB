package sqltypes

import (
	"bytes"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsonrw"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	typeKVRow    = 0x00
	typeJointRow = 0x01
)

// SQLRow defines the interface used in SQL execution.
type SQLRow interface {
	Get(key string) any
	GetWithoutCache(key string) any
	Gets(index int, column string) any
	GetColumns(keys []string) ([]any, error)
	Set(key string, val any)
	Exist(key string) bool
	PrimaryKey() int64
	Size() int
}

// document is an alias for map[string]interface{}, it should not be confused
// with the Row struct, which implements the SQLRow interface.
type document map[string]any

func (doc *document) UnmarshalBSON(data []byte) error {
	if data == nil {
		return nil
	}
	var item map[string]any
	err := unmarshalBSONWithRegistry(data, &item)
	if err != nil {
		return fmt.Errorf("failed to unmarshal document: %w", err)
	}
	for key, val := range item {
		item[key] = fixUnmarshalledValue(val)
	}
	*doc = item
	return nil
}

// KVRow is a SQLRow implementation that stores data from the KV storage.
// It is designed to avoid full decoding of the protobuf data.
// ExprValues is used to cache the values of expressions set on the row.
// ColumnCache is used to cache the values of columns that are repeatedly accessed in the row.
// CachedColumnMarks is used to mark whether a column’s value has already been cached.
// To retrieve a cached value, first use ReusedColumnIndex to obtain the column index in ColumnCache,
// then check CachedColumnMarks to determine whether the column has already been cached.
// If it has, access the cached value via ColumnCache[columnIndex].
// Only columns that are accessed repeatedly are cached.
type KVRow struct {
	Raw        []byte   `bson:"data"`
	PKey       uint64   `bson:"pkey"`
	ExprValues document `bson:"cache"`

	Values      []KVValue  `bson:"-"`
	ChunkValues []KVValue  `bson:"chunk"`
	meta        *KVRowMeta `bson:"-"`
}

type KVValue struct {
	Valid bool `bson:"valid"`
	Value any  `bson:"value"`
}

func (v *KVValue) UnmarshalBSON(data []byte) error {
	if data == nil {
		return nil
	}
	type alias KVValue
	var item alias
	err := unmarshalBSONWithRegistry(data, &item)
	if err != nil {
		return fmt.Errorf("failed to unmarshal KVValue: %w", err)
	}
	v.Valid = item.Valid
	v.Value = fixUnmarshalledValue(item.Value)
	return nil
}

type KVRowMeta struct {
	Descriptor protoreflect.MessageDescriptor
	// FieldNames map column keys to its field names. (i.e. foo -> _foo)
	FieldNames map[string]protoreflect.Name
	// ReusedColumnIndex records the mapping from repeatedly accessed columns
	// to their corresponding indices in KVRow.ColumnCache.
	ReusedColumnIndex map[string]int
	// ChunkedColumnIndex  records the mapping from chunked columns to their
	// corresponding indices in KVRow.ChunkValues
	ChunkedColumnIndex map[string]int
}

func NewKVRow(pkey uint64, raw []byte, meta *KVRowMeta) *KVRow {
	return &KVRow{
		Raw:         raw,
		PKey:        pkey,
		Values:      make([]KVValue, len(meta.ReusedColumnIndex)),
		ChunkValues: make([]KVValue, len(meta.ChunkedColumnIndex)),
		meta:        meta,
	}
}

func NewKVRowMeta(descriptor protoreflect.MessageDescriptor, keys []string, reusedColumnIndex, chunkedColumnIndex map[string]int) *KVRowMeta {
	var meta KVRowMeta
	meta.Descriptor = descriptor
	meta.FieldNames = make(map[string]protoreflect.Name)
	meta.ReusedColumnIndex = reusedColumnIndex
	meta.ChunkedColumnIndex = chunkedColumnIndex

	for _, key := range keys {
		meta.FieldNames[key] = protoreflect.Name("_" + key)
	}

	return &meta
}

func (row *KVRow) Get(key string) any {
	if key == "_pk" {
		return float64(row.PKey)
	}

	if row.ExprValues != nil {
		val, ok := row.ExprValues[key]
		if ok {
			return val
		}
	}

	if row.meta == nil {
		return nil
	}

	columnIndex, reused := row.meta.ReusedColumnIndex[key]
	if reused && row.Values[columnIndex].Valid {
		return row.Values[columnIndex].Value
	}

	if row.meta.Descriptor == nil {
		return nil
	}

	chunkedColumnIndex, ok := row.meta.ChunkedColumnIndex[key]
	if ok && row.ChunkValues[chunkedColumnIndex].Valid {
		v := row.ChunkValues[chunkedColumnIndex].Value
		if reused {
			row.Values[columnIndex] = KVValue{
				Valid: true,
				Value: v,
			}
		}
		return v
	}

	fieldName := row.meta.FieldNames[key]
	v := UnmarshalPbField(row.Raw, row.meta.Descriptor, fieldName)

	if reused {
		row.Values[columnIndex] = KVValue{
			Valid: true,
			Value: v,
		}
	}

	return v
}

func (row *KVRow) GetWithoutCache(key string) any {
	if key == "_pk" {
		return float64(row.PKey)
	}

	if row.ExprValues != nil {
		val, ok := row.ExprValues[key]
		if ok {
			return val
		}
	}

	if row.meta == nil {
		return nil
	}

	if columnIndex, reused := row.meta.ReusedColumnIndex[key]; reused {
		if row.Values[columnIndex].Valid {
			return row.Values[columnIndex].Value
		}
	}

	if row.meta.Descriptor == nil {
		return nil
	}

	chunkedColumnIndex, ok := row.meta.ChunkedColumnIndex[key]
	if ok && row.ChunkValues[chunkedColumnIndex].Valid {
		v := row.ChunkValues[chunkedColumnIndex].Value
		return v
	}

	fieldName := row.meta.FieldNames[key]
	v := UnmarshalPbField(row.Raw, row.meta.Descriptor, fieldName)

	return v
}

func (row *KVRow) GetColumns(keys []string) ([]any, error) {
	values := make([]any, len(keys))
	pendingFieldNames := make([]protoreflect.Name, 0, len(keys))
	pendingPositions := make([]int, 0, len(keys))

	for i, key := range keys {
		if key == "_pk" {
			values[i] = float64(row.PKey)
			continue
		}

		if row.ExprValues != nil {
			val, ok := row.ExprValues[key]
			if ok {
				values[i] = val
				continue
			}
		}

		if row.meta == nil {
			continue
		}

		columnIndex, reused := row.meta.ReusedColumnIndex[key]
		if reused && row.Values[columnIndex].Valid {
			values[i] = row.Values[columnIndex].Value
			continue
		}

		if row.meta.Descriptor == nil {
			continue
		}

		chunkedColumnIndex, ok := row.meta.ChunkedColumnIndex[key]
		if ok && row.ChunkValues[chunkedColumnIndex].Valid {
			values[i] = row.ChunkValues[chunkedColumnIndex].Value
			continue
		}

		pendingFieldNames = append(pendingFieldNames, row.meta.FieldNames[key])
		pendingPositions = append(pendingPositions, i)
	}

	if len(pendingFieldNames) == 0 {
		return values, nil
	}

	pbValues, err := UnmarshalAllPbFields(row.Raw, row.meta.Descriptor, pendingFieldNames)
	if err != nil {
		return values, err
	}

	for i, value := range pbValues {
		values[pendingPositions[i]] = value
	}

	return values, nil
}

func (row *KVRow) Gets(index int, column string) any {
	return row.Get(column)
}

func (row *KVRow) Set(key string, val any) {
	if row.ExprValues == nil {
		row.ExprValues = make(document)
	}
	row.ExprValues[key] = val
}

func (row *KVRow) SetChunkValue(key string, value any) {
	if row.meta.ChunkedColumnIndex == nil {
		return
	}

	columnIndex, ok := row.meta.ChunkedColumnIndex[key]
	if !ok {
		return
	}

	row.ChunkValues[columnIndex] = KVValue{
		Valid: true,
		Value: value,
	}
}

func (row *KVRow) Exist(key string) bool {
	if key == "_pk" {
		return true
	}

	if row.ExprValues != nil {
		_, ok := row.ExprValues[key]
		if ok {
			return true
		}
	}

	if row.meta == nil {
		return false
	}

	columnIndex, reused := row.meta.ReusedColumnIndex[key]
	if reused {
		if row.Values[columnIndex].Valid {
			return row.Values[columnIndex].Value != nil
		}
	}

	fieldName := row.meta.FieldNames[key]
	if row.meta.Descriptor.Fields().ByName(fieldName) == nil {
		return false
	}
	v := UnmarshalPbField(row.Raw, row.meta.Descriptor, fieldName)

	if reused {
		row.Values[columnIndex] = KVValue{
			Valid: true,
			Value: v,
		}
	}

	return v != nil
}

func (row *KVRow) PrimaryKey() int64 {
	return int64(row.PKey)
}

func (row *KVRow) Size() int {
	var size int

	size += len(row.Raw)
	size += sizeOfPKey

	for key, val := range row.ExprValues {
		size += SizeOf(key)
		size += SizeOf(val)
	}

	for _, v := range row.Values {
		size += SizeOf(v.Value)
	}

	return size
}

func (row *KVRow) FillRowMetas(metas map[int]*KVRowMeta) {
	if _, ok := metas[-1]; !ok {
		metas[-1] = row.meta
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

func (row DocRow) GetWithoutCache(key string) any {
	return row.Get(key)
}

func (row *DocRow) GetColumns(keys []string) ([]any, error) {
	values := make([]any, len(keys))
	for i, key := range keys {
		values[i] = row.Get(key)
	}

	return values, nil
}

func (row DocRow) Gets(index int, column string) any {
	return row.Get(column)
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
type Row map[string]any

func (row Row) Get(key string) any {
	return row[key]
}

func (row Row) GetWithoutCache(key string) any {
	return row.Get(key)
}

func (row Row) GetColumns(keys []string) ([]any, error) {
	values := make([]any, len(keys))
	for i, key := range keys {
		values[i] = row.Get(key)
	}

	return values, nil
}

func (row Row) Gets(index int, column string) any {
	return row.Get(column)
}

func (row Row) Set(key string, val any) {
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

func (row *JointRow) Get(key string) any {
	return row.Cache[key]
}

func (row *JointRow) GetWithoutCache(key string) any {
	return row.Get(key)
}

func (row *JointRow) GetColumns(keys []string) ([]any, error) {
	values := make([]any, len(keys))
	for i, key := range keys {
		values[i] = row.Get(key)
	}

	return values, nil
}

func (row *JointRow) GetsColumns(index int, keys []string) ([]any, error) {
	child := row.children[index]
	if child == nil {
		values := make([]any, len(keys))
		return values, nil
	}
	return child.GetColumns(keys)
}

func (row *JointRow) Set(key string, val any) {
	row.Cache[key] = val
}

func (row *JointRow) Sets(key string, val any) {
	row.Cache[key] = val
}

func (row *JointRow) Exist(key string) bool {
	_, ok := row.Cache[key]
	return ok
}

func (row *JointRow) Gets(index int, column string) any {
	child := row.children[index]
	if child == nil {
		return nil
	}
	return child.GetWithoutCache(column)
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

func (row *JointRow) FillRowMetas(metas map[int]*KVRowMeta) {
	for i, child := range row.children {
		kvRow, ok := child.(*KVRow)
		if !ok {
			continue
		}
		if _, ok := metas[i]; !ok {
			metas[i] = kvRow.meta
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
		return marshalAppendBSONWithRegistry(buf, docRow)
	}

	jointRow, ok := row.(*JointRow)
	if !ok {
		buf = protowire.AppendVarint(buf, typeKVRow)
		return marshalAppendBSONWithRegistry(buf, row)
	}

	buf = protowire.AppendVarint(buf, typeJointRow)

	buf = protowire.AppendVarint(buf, uint64(len(jointRow.children)))
	for index, child := range jointRow.children {
		if literalRow, ok := child.(Row); ok {
			child = NewDocRow(literalRow)
		}
		chunk, err := marshalBSONWithRegistry(child)
		if err != nil {
			return nil, err
		}

		buf = protowire.AppendVarint(buf, uint64(index))
		buf = protowire.AppendBytes(buf, chunk)
	}

	chunk, err := marshalBSONWithRegistry(jointRow.Cache)
	if err != nil {
		return nil, err
	}
	buf = protowire.AppendBytes(buf, chunk)

	return buf, nil
}

func UnmarshalSQLRow(metas map[int]*KVRowMeta, data []byte) (SQLRow, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	} else if data[0] == typeKVRow {
		row := new(KVRow)
		err := unmarshalBSONWithRegistry(data[1:], row)
		row.meta = metas[-1]
		if row.meta != nil {
			row.Values = make([]KVValue, len(row.meta.ReusedColumnIndex))
			row.ChunkValues = make([]KVValue, len(row.meta.ChunkedColumnIndex))
		}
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
		err := unmarshalBSONWithRegistry(chunk, child)
		if err != nil {
			return nil, err
		}
		child.meta = metas[int(index)]
		if child.meta != nil {
			child.Values = make([]KVValue, len(child.meta.ReusedColumnIndex))
			child.ChunkValues = make([]KVValue, len(child.meta.ChunkedColumnIndex))
		}
		row.children[int(index)] = child
	}

	chunk, offset := protowire.ConsumeBytes(data)
	if offset < 0 {
		return nil, fmt.Errorf("failed to consume bytes")
	}

	err := unmarshalBSONWithRegistry(chunk, &row.Cache)
	if err != nil {
		return nil, err
	}

	return row, nil
}

func marshalAppendBSONWithRegistry(dst []byte, val any) ([]byte, error) {
	buf := bytes.NewBuffer(dst)
	enc, err := newBSONEncoder(buf)
	if err != nil {
		return nil, err
	}
	if err := enc.Encode(val); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func marshalBSONWithRegistry(val any) ([]byte, error) {
	return marshalAppendBSONWithRegistry(nil, val)
}

func unmarshalBSONWithRegistry(data []byte, val any) error {
	dec, err := newBSONDecoder(data)
	if err != nil {
		return err
	}
	return dec.Decode(val)
}

func newBSONEncoder(buf *bytes.Buffer) (*bson.Encoder, error) {
	vw, err := bsonrw.NewBSONValueWriter(buf)
	if err != nil {
		return nil, err
	}
	enc, err := bson.NewEncoder(vw)
	if err != nil {
		return nil, err
	}
	if err := enc.SetRegistry(DefaultBSONRegistry); err != nil {
		return nil, err
	}
	return enc, nil
}

func newBSONDecoder(data []byte) (*bson.Decoder, error) {
	dec, err := bson.NewDecoder(bsonrw.NewBSONDocumentReader(data))
	if err != nil {
		return nil, err
	}
	if err := dec.SetRegistry(DefaultBSONRegistry); err != nil {
		return nil, err
	}
	return dec, nil
}

func fixUnmarshalledValue(val any) any {
	switch x := val.(type) {
	case time.Time:
		return x.Local()
	case []any:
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
	case map[string]any:
		return fixUnmarshalledMaps(x)
	default:
		return val
	}
}

func fixUnmarshalledMaps(value map[string]any) any {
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

	elements, _ := value["elements"].([]any)
	for _, ele := range elements {
		if v, ok := ele.(map[string]any); ok {
			ele = fixUnmarshalledLinkedRow(v)
		}
		slice.Elements = append(slice.Elements, ele)
	}

	return slice
}

func fixUnmarshalledLinkedRow(value map[string]any) any {
	if _, ok := value["displayvalue"]; !ok {
		return value
	}

	if _, ok := value["pk"]; ok {
		autoLinkedRow := new(AutoLinkedRow)

		autoLinkedRow.PrimaryKey, _ = value["pk"].(int64)

		displayValue := value["displayvalue"]
		if d, ok := displayValue.(map[string]any); ok {
			displayValue = fixUnmarshalledMaps(d)
		}
		autoLinkedRow.DisplayValue = displayValue

		return autoLinkedRow
	}

	linkedRow := new(LinkedRow)

	linkedRow.RowID, _ = value["rowid"].(string)
	linkedRow.Ctime, _ = value["ctime"].(int64)

	displayValue := value["displayvalue"]
	if d, ok := displayValue.(map[string]any); ok {
		displayValue = fixUnmarshalledMaps(d)
	}
	linkedRow.DisplayValue = displayValue

	return linkedRow
}
