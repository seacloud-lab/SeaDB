package sqltypes

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unsafe"

	"github.com/bytedance/sonic"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsoncodec"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Used for convert objects to string
// For example, computing hash codes in a hash group.
type HashKeyConverter interface {
	EncodeHashKey() []byte
}

// LinkedRow is a linked row in a link.
type LinkedRow struct {
	PrimaryKey   int64 `json:"_pk" bson:"pk"`
	DisplayValue any   `json:"display_value" bson:"displayvalue"`
}

// String
// used to calculate the hash code when hashing groups
func (l *LinkedRow) EncodeHashKey() []byte {
	return EncodeValue(l.DisplayValue)
}

// SQLSlice is a slice containing the type information for its elements
type SQLSlice struct {
	// ElmtKind is the kind for the elements
	// This kind can be string, float, time, bool, other, or LinkedRow.
	// When elements are slices, they'll be merged into a single slice, with all their elements pulled up to the top level slice.
	ElmtKind Kind `bson:"elmtkind"`
	// DisplayValKind is the kind for the display value of a linked row.
	// Only set when element kind is KindLinkedRow.
	// DisplayValKind can only be string, float, duration, time, or SQLSlice.
	DisplayValKind Kind          `bson:"displayvalkind"`
	Elements       []interface{} `bson:"elements"`
}

func NewSQLSlice(elmtKind Kind) *SQLSlice {
	slice := new(SQLSlice)
	slice.Elements = make([]interface{}, 0)
	slice.ElmtKind = elmtKind
	return slice
}

func (s *SQLSlice) MarshalJSON() ([]byte, error) {
	if s.Elements == nil {
		return sonic.Marshal(make([]interface{}, 0))
	}
	return sonic.Marshal(s.Elements)
}

// DisplayValue returns the first element when the slice length is 1 or the element kind is String or Boolean, otherwise it returns nil.
func (s *SQLSlice) DisplayValue() (Kind, interface{}) {
	kind := s.ElmtKind

	if len(s.Elements) == 0 {
		return kind, nil
	}

	if len(s.Elements) > 1 {
		// for other kind like number and datetime, we only return it if there is only 1 element.
		if kind != KindString && kind != KindBool {
			return kind, nil
		}
	}

	element := s.Elements[0]
	switch v := element.(type) {
	case *LinkedRow:
		slice, ok := v.DisplayValue.(*SQLSlice)
		if ok {
			return slice.DisplayValue()
		}
		return kind, v.DisplayValue
	}
	return kind, element
}

// FirstDisplayValue returns the value of first element in SQLSlice.
func (s *SQLSlice) FirstDisplayValue() (Kind, interface{}) {
	if len(s.Elements) == 0 {
		return s.ElmtKind, nil
	}
	if v, ok := s.Elements[0].(*LinkedRow); ok {
		slice, ok := v.DisplayValue.(*SQLSlice)
		if ok {
			return slice.FirstDisplayValue()
		}
		return s.DisplayValKind, v.DisplayValue
	}
	return s.ElmtKind, s.Elements[0]
}

func (s *SQLSlice) Has(v interface{}) (bool, error) {
	for _, e := range s.Elements {
		if linkedRow, ok := e.(*LinkedRow); ok {
			e = linkedRow.DisplayValue
		}
		if CompareAscNF(e, v) == 0 {
			return true, nil
		}
	}
	return false, nil
}

func (s *SQLSlice) Like(pattern *regexp.Regexp, matchCase bool) bool {
	_, displayValue := s.DisplayValue()
	if displayValue == nil {
		return false
	}
	str, _ := displayValue.(string)
	if !matchCase {
		str = strings.ToLower(str)
	}
	return pattern.MatchString(str)
}

// String
// We implement this func String() to calculate the hash code for SQLSlice.
// It will be will be called automatically when computing the hashCode.
func (s *SQLSlice) EncodeHashKey() []byte {
	if s == nil {
		return nil
	}
	if len(s.Elements) == 0 {
		return nil
	}
	buf := new(bytes.Buffer)
	buf.WriteString("[")
	for i, elem := range s.Elements {
		if i != 0 {
			buf.WriteRune(',')
		}
		if c, ok := elem.(HashKeyConverter); ok {
			buf.Write(c.EncodeHashKey())
		} else {
			buf.Write(EncodeValue(elem))
		}
	}
	buf.WriteString("]")
	return buf.Bytes()
}

// EncodeValue encodes a value into a binary format so that it can be
// concatenated with other encoded values, for example as part of a hash key.
func EncodeValue(v any) []byte {
	var buf [8]byte

	switch x := v.(type) {
	case HashKeyConverter:
		hashKey := x.EncodeHashKey()
		return hashKey
	case string:
		nBlock := (len(x) + 7) / 8
		if nBlock == 0 {
			nBlock = 1
		}
		strBuf := make([]byte, nBlock*9)
		for i, j := 0, 0; i < len(x); i, j = i+1, j+1 {
			strBuf[j] = x[i]
			if (i+1)%8 == 0 {
				j++
				strBuf[j] = '\x09'
			}
		}
		n := len(x) - (nBlock-1)*8
		strBuf[len(strBuf)-1] = byte('\x00' + n)
		return strBuf
	case float64:
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(x))
		return buf[:]
	case float32:
		binary.LittleEndian.PutUint32(buf[:4], math.Float32bits(x))
		return buf[:4]
	case int64:
		binary.LittleEndian.PutUint64(buf[:], uint64(x))
		return buf[:]
	case bool:
		if x {
			return []byte{1}
		} else {
			return []byte{0}
		}
	case Time, time.Time:
		t, _ := GetRealTime(x)
		dt := primitive.NewDateTimeFromTime(t)
		binary.BigEndian.PutUint64(buf[:], uint64(dt))
		buf[0] ^= 128
		return buf[:]
	default:
		v := fmt.Sprint(x)
		return []byte(v)
	}
}

type CompiledPattern struct {
	re  *regexp.Regexp
	err error
}

func CompilePattern(pattern, escape string, matchCase bool) *CompiledPattern {
	if escape != "\\" {
		pattern = strings.NewReplacer(escape+escape, escape, escape, "\\", "\\", "\\\\").Replace(pattern)
	}

	if !matchCase {
		pattern = strings.ToLower(pattern)
	}

	// escape all regular expression characters.
	pattern = regexp.QuoteMeta(pattern)

	pattern = strings.Replace(pattern, "%", "[\\d\\D]*", -1)
	pattern = strings.Replace(pattern, "_", ".", -1)

	pattern = "^" + pattern + "$"

	var cp CompiledPattern
	cp.re, cp.err = regexp.Compile(pattern)
	return &cp
}

func (cp *CompiledPattern) Match(value interface{}, matchCase bool) bool {
	if cp.err != nil {
		return false
	}

	if v, ok := value.(*SQLSlice); ok {
		return v.Like(cp.re, matchCase)
	}

	v, _ := value.(string)
	if !matchCase {
		v = strings.ToLower(v)
	}
	return cp.re.MatchString(v)
}

var DefaultBSONRegistry = buildBSONRegistry()

func buildBSONRegistry() *bsoncodec.Registry {
	reg := bson.NewRegistry()
	reg.RegisterTypeMapEntry(bson.TypeEmbeddedDocument, reflect.TypeOf(map[string]any{}))
	reg.RegisterTypeMapEntry(bson.TypeArray, reflect.TypeOf([]any{}))
	reg.RegisterTypeMapEntry(bson.TypeDateTime, reflect.TypeOf(time.Time{}))
	return reg
}

// Compare is deprecated, use CompareAscNF/CompareAscNL or
// CompareDescNF/CompareDescNL instead.
func Compare(a, b interface{}) int {
	return CompareAscNF(a, b)
}

// CompareAscNF compares two values in ascending order, NULLs appear first.
func CompareAscNF(v1, v2 interface{}) int {
	n1, n2 := IsNull(v1), IsNull(v2)
	if n1 && n2 {
		return 0
	} else if n1 {
		return -1
	} else if n2 {
		return +1
	}
	return compare(v1, v2)
}

// CompareAscNL compares two values in ascending order, NULLs appear last.
func CompareAscNL(v1, v2 interface{}) int {
	n1, n2 := IsNull(v1), IsNull(v2)
	if n1 && n2 {
		return 0
	} else if n1 {
		return +1
	} else if n2 {
		return -1
	}
	return compare(v1, v2)
}

// CompareDescNF compares two values in descending order, NULLs appear first.
func CompareDescNF(v1, v2 interface{}) int {
	n1, n2 := IsNull(v1), IsNull(v2)
	if n1 && n2 {
		return 0
	} else if n1 {
		return -1
	} else if n2 {
		return +1
	}
	return -compare(v1, v2)
}

// CompareDescNL compares two values in descending order, NULLs appear last.
func CompareDescNL(v1, v2 interface{}) int {
	n1, n2 := IsNull(v1), IsNull(v2)
	if n1 && n2 {
		return 0
	} else if n1 {
		return +1
	} else if n2 {
		return -1
	}
	return -compare(v1, v2)
}

// IsNull checks NULL values in SQL execution.
func IsNull(v interface{}) bool {
	if v == nil {
		return true
	}
	x, ok := v.(*SQLSlice)
	if !ok {
		return false
	}
	return x == nil || len(x.Elements) == 0
}

func compare(v1, v2 interface{}) int {
	switch x := v1.(type) {
	case bool:
		y, _ := v2.(bool)
		if x == y {
			return 0
		} else if x {
			return +1
		} else {
			return -1
		}
	case float64:
		y, _ := ToFloat64(v2)
		if x == y {
			return 0
		} else if x > y {
			return +1
		} else {
			return -1
		}
	case float32:
		if y, ok := v2.(float32); ok {
			if x == y {
				return 0
			} else if x > y {
				return +1
			} else {
				return -1
			}
		} else {
			y, _ := ToFloat64(v2)
			if float64(x) == y {
				return 0
			} else if float64(x) > y {
				return +1
			} else {
				return -1
			}
		}
	case int64:
		if y, ok := v2.(int64); ok {
			if x == y {
				return 0
			} else if x > y {
				return +1
			} else {
				return -1
			}
		} else {
			y, _ := ToFloat64(v2)
			if float64(x) == y {
				return 0
			} else if float64(x) > y {
				return +1
			} else {
				return -1
			}
		}
	case string:
		y, _ := v2.(string)
		return strings.Compare(x, y)
	case time.Time:
		y, _ := GetRealTime(v2)
		if x.Equal(y) {
			return 0
		} else if x.After(y) {
			return +1
		} else {
			return -1
		}
	case Time:
		return compare(x.Time, v2)
	case []string:
		y, _ := v2.([]string)
		if y == nil {
			return +1
		}
		for i := 0; i < len(x) && i < len(y); i++ {
			c := strings.Compare(x[i], y[i])
			if c != 0 {
				return c
			}
		}
		if len(x) == len(y) {
			return 0
		} else if len(x) > len(y) {
			return +1
		} else {
			return -1
		}
	case *SQLSlice:
		y, _ := v2.(*SQLSlice)
		if y == nil {
			return +1
		}
		for i := 0; i < len(x.Elements) && i < len(y.Elements); i++ {
			c := compare(x.Elements[i], y.Elements[i])
			if c != 0 {
				return c
			}
		}
		if len(x.Elements) == len(y.Elements) {
			return 0
		} else if len(x.Elements) > len(y.Elements) {
			return +1
		} else {
			return -1
		}
	case *LinkedRow:
		y, _ := v2.(*LinkedRow)
		if y == nil {
			return +1
		}
		return CompareAscNF(x.DisplayValue, y.DisplayValue)
	default:
		return 0
	}
}

func ToFloat64(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int64:
		return float64(v), true
	}
	return 0, false
}

func ToFloat32(value any) (float32, bool) {
	switch v := value.(type) {
	case float64:
		return float32(v), true
	case float32:
		return v, true
	case int64:
		return float32(v), true
	}
	return 0, false
}

func ToInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case float64:
		return int64(v), true
	case float32:
		return int64(v), true
	case int64:
		return v, true
	}
	return 0, false
}

// IsNullValue checks whether the value is null. It is designed for data that
// fetched from dtable server, not for internal data.
func IsNullValue(value interface{}, kind Kind, colType string) bool {
	if value == nil {
		return true
	}

	if v, ok := value.(string); ok && v == "" {
		return true
	}

	// case 1: column types with empty array or empty map value.
	switch colType {
	case "image", "file", "multiple-select", "collaborator":
		if v, ok := value.([]interface{}); ok && len(v) == 0 {
			return true
		}
	case "long-text", "geolocation":
		if v, ok := value.(map[string]interface{}); ok && len(v) == 0 {
			return true
		}
	}

	// case 2: special rules for a few columns
	if colType == "long-text" {
		if v, ok := value.(map[string]interface{}); ok && v["text"] == nil {
			return true
		}
	} else if colType == "geolocation" {
		if v, ok := value.(map[string]interface{}); ok {
			fields := []string{
				"province", "city", "district", "detail",
				"country_region", "lng", "lat", "lngLat", "address",
			}
			nulls := true
			for _, field := range fields {
				if v[field] != nil && v[field] != "" {
					nulls = false
					break
				}
			}
			if nulls {
				return true
			}
		}
	}

	return false
}

const (
	sizeOfPKey      = int(unsafe.Sizeof(uint64(0)))
	sizeOfBool      = int(unsafe.Sizeof(bool(false)))
	sizeOfFloat     = int(unsafe.Sizeof(float64(0)))
	sizeOfFloat32   = int(unsafe.Sizeof(float32(0)))
	sizeOfInt       = int(unsafe.Sizeof(int64(0)))
	sizeOfString    = int(unsafe.Sizeof(string("")))
	sizeOfTime      = int(unsafe.Sizeof(time.Time{}))
	sizeOfSlice     = int(unsafe.Sizeof([]string{}))
	sizeOfPointer   = int(unsafe.Sizeof(uintptr(0)))
	sizeOfSQLSlice  = int(unsafe.Sizeof(SQLSlice{}))
	sizeOfLinkedRow = int(unsafe.Sizeof(LinkedRow{}))
)

func SizeOf(a interface{}) int {
	switch x := a.(type) {
	case bool:
		return sizeOfBool
	case float64:
		return sizeOfFloat
	case float32:
		return sizeOfFloat32
	case int64:
		return sizeOfInt
	case string:
		return sizeOfString + len(x)
	case time.Time:
		return sizeOfTime
	case []string:
		size := sizeOfSlice
		for _, s := range x {
			size += SizeOf(s)
		}
		return size
	case *SQLSlice:
		size := sizeOfPointer
		if x == nil {
			return size
		}
		size += sizeOfSQLSlice
		for _, e := range x.Elements {
			size += SizeOf(e)
		}
		return size
	case *LinkedRow:
		size := sizeOfPointer
		if x == nil {
			return size
		}
		size += sizeOfLinkedRow
		size += SizeOf(x.DisplayValue)
		return size
	}
	return 0
}

// Links represents one-way connections between rows, it maps row id to the
// linked row ids.
type Links map[string][]string

type TableStats struct {
	CreatedAt int64            `json:"created_at"`
	RowCount  int64            `json:"row_count"`
	TableSize int64            `json:"table_size"`
	IndexSize map[string]int64 `json:"index_size"`
}

type ColumnStats struct {
	CreatedAt     int64    `json:"created_at"`
	RowCount      int64    `json:"row_count"`
	NullFreq      float64  `json:"null_freq"`
	ElementsCount float64  `json:"elements_count"`
	Buckets       []Bucket `json:"buckets"`
}

type Bucket struct {
	Begin any `json:"begin"`
	End   any `json:"end"`
	// Freq is the cumulative frequency of the end value in the bucket.
	// Note: null values are not counted in the frequency.
	Freq float64 `json:"freq"`
	// Dist is the number of distinct values in the bucket.
	Dist int64 `json:"dist"`
}

// AutoLinkInfo describes one resolved auto-link column, independently of which
// outputs a query requests.
type AutoLinkInfo struct {
	BaseID         string
	ColumnKey      string
	TableID        string
	TableName      string
	OtherTableID   string
	OtherTableName string
	SrcMatchColumn *Column
	DstMatchColumn *Column
	// DisplayColumn supplies the auto-link's display value type and formatting.
	DisplayColumn *Column
}

// LinkFormulaInfo describes one resolved lookup or rollup column. It is also
// passed to execution after query planning selects the formulas to compute.
type LinkFormulaInfo struct {
	ColumnKey       string
	Formula         string // lookup or rollup
	SummaryMethod   string // Rollup method; unused by lookup.
	Kind            Kind   // Result kind, inferred before expression checking.
	ElmtKind        Kind   // Flattened lookup element kind, or the scalar result kind.
	TargetColumnKey string
	TargetColumn    *Column
}

func ResolveLinkFormula(linkColumn, linkedColumn *Column) (LinkFormulaInfo, error) {
	info := LinkFormulaInfo{
		ColumnKey:       linkColumn.Key,
		Formula:         linkColumn.DataString("formula"),
		SummaryMethod:   linkColumn.DataString("summary_method"),
		TargetColumnKey: linkedColumn.Key,
		TargetColumn:    linkedColumn,
	}

	valid := linkedColumn.CanMatchAutoLink() || linkedColumn.Type == "multiple-select"
	if linkedColumn.Type == "list" {
		switch linkedColumn.DataString("list_type") {
		case "text", "float64", "float32", "int64", "bool", "datetime":
			valid = true
		}
	}
	if !valid {
		return info, fmt.Errorf("unsupported linked column type %s", linkedColumn.Type)
	}

	switch info.Formula {
	case "lookup":
		info.Kind, info.ElmtKind = KindSlice, linkedColumn.Kind
		if linkedColumn.Kind == KindSlice {
			info.ElmtKind = linkedColumn.ElmtKind
		}
	case "rollup":
		switch info.SummaryMethod {
		case "sum", "average":
			if linkedColumn.Kind != KindFloat64 && linkedColumn.Kind != KindFloat32 && linkedColumn.Kind != KindInt {
				return info, fmt.Errorf("%s requires a numeric linked column", info.SummaryMethod)
			}
			info.Kind = KindFloat64
		case "count":
			info.Kind = KindInt
		case "min", "max":
			if linkedColumn.Kind == KindSlice {
				return info, fmt.Errorf("unsupported linked column for %s", info.SummaryMethod)
			}
			info.Kind = linkedColumn.Kind
		case "concatenate":
			info.Kind = KindString
		default:
			return info, fmt.Errorf("invalid summary_method %s", info.SummaryMethod)
		}
		info.ElmtKind = info.Kind
	default:
		return info, fmt.Errorf("invalid formula %s", info.Formula)
	}

	return info, nil
}
