package sqltypes

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsoncodec"
	"go.mongodb.org/mongo-driver/bson/bsontype"
)

// Used for convert objects to string
// For example, computing hash codes in a hash group.
type StringConverter interface {
	ConvertToString() string
}

// LinkedRow is a linked row in a link. ctime is used for sorting the rows.
type LinkedRow struct {
	RowID        string      `json:"row_id" bson:"rowid"`
	DisplayValue interface{} `json:"display_value" bson:"displayvalue"`
	Ctime        int64       `json:"-" bson:"ctime"`
}

// String
// used to calculate the hash code when hashing groups
func (l *LinkedRow) ConvertToString() string {
	return fmt.Sprint(l.DisplayValue)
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
		return json.Marshal(make([]interface{}, 0))
	}
	return json.Marshal(s.Elements)
}

// DisplayValue returns the first element when the slice length is 1 or the element kind is String or Boolean, otherwise it returns nil.
func (s *SQLSlice) DisplayValue() (Kind, interface{}) {
	kind := s.ElmtKind
	if s.ElmtKind == KindLinkedRow {
		kind = s.DisplayValKind
	}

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
	switch v2 := v.(type) {
	case float64:
		if s.ElmtKind != KindLinkedRow {
			for _, e := range s.Elements {
				v1, _ := e.(float64)
				if v1 == v2 {
					return true, nil
				}
			}
			return false, nil
		}

		return s.isInLinkedRows(v), nil
	case bool:
		if s.ElmtKind != KindLinkedRow {
			for _, e := range s.Elements {
				v1, _ := e.(bool)
				if v1 == v2 {
					return true, nil
				}
			}
			return false, nil
		}

		return s.isInLinkedRows(v), nil
	case string:
		if s.ElmtKind != KindLinkedRow {
			for _, e := range s.Elements {
				v1, _ := e.(string)
				if v1 == v2 {
					return true, nil
				}
			}
			return false, nil
		}

		return s.isInLinkedRows(v), nil
	case time.Time:
		if s.ElmtKind != KindLinkedRow {
			for _, e := range s.Elements {
				v1, _ := GetRealTime(e)
				if v1.Unix() == v2.Unix() {
					return true, nil
				}
			}
			return false, nil
		}
	case Time:
		if s.ElmtKind != KindLinkedRow {
			for _, e := range s.Elements {
				v1, _ := GetRealTime(e)
				if v1.Unix() == v2.Unix() {
					return true, nil
				}
			}
			return false, nil
		}
		return s.isInLinkedRows(v), nil
	}

	return false, fmt.Errorf("unsupported type of value")
}

func (s *SQLSlice) isInLinkedRows(v interface{}) bool {
	if s.DisplayValKind == KindFloat || s.DisplayValKind == KindDuration {
		v1, _ := v.(float64)
		for _, e := range s.Elements {
			row, _ := e.(*LinkedRow)
			v2, ok := row.DisplayValue.(float64)
			if !ok {
				continue
			}
			if v1 == v2 {
				return true
			}
		}
	} else if s.DisplayValKind == KindString {
		v1, _ := v.(string)
		for _, e := range s.Elements {
			row, _ := e.(*LinkedRow)
			v2, ok := row.DisplayValue.(string)
			if !ok {
				continue
			}
			if v1 == v2 {
				return true
			}
		}
	} else if s.DisplayValKind == KindBool {
		v1, _ := v.(bool)
		for _, e := range s.Elements {
			row, _ := e.(*LinkedRow)
			v2, ok := row.DisplayValue.(bool)
			if !ok {
				continue
			}
			if v1 == v2 {
				return true
			}
		}
	} else if s.DisplayValKind == KindTime {
		v1, _ := GetRealTime(v)
		for _, e := range s.Elements {
			row, _ := e.(*LinkedRow)
			v2, ok := GetRealTime(row.DisplayValue)
			if !ok {
				continue
			}
			if v1.Unix() == v2.Unix() {
				return true
			}
		}
	} else if s.DisplayValKind == KindSlice {
		for _, e := range s.Elements {
			row, _ := e.(*LinkedRow)
			slice, ok := row.DisplayValue.(*SQLSlice)
			if !ok {
				continue
			}
			has, err := slice.Has(v)
			if err != nil {
				continue
			}
			if has {
				return true
			}
		}
	}

	return false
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
func (s *SQLSlice) ConvertToString() string {
	if s == nil {
		return "<nil>"
	}
	if len(s.Elements) == 0 {
		return "[]"
	}
	buf := new(bytes.Buffer)
	buf.WriteString("[")
	for i, elem := range s.Elements {
		if i != 0 {
			buf.WriteRune(',')
		}
		if c, ok := elem.(StringConverter); ok {
			buf.WriteString(fmt.Sprintf("%T: %v", elem, c.ConvertToString()))
		} else {
			buf.WriteString(fmt.Sprintf("%T: %v", elem, elem))
		}
	}
	buf.WriteString("]")
	return buf.String()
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
	rb := bson.NewRegistryBuilder()
	rb = rb.RegisterTypeMapEntry(bsontype.EmbeddedDocument, reflect.TypeOf(map[string]interface{}{}))
	rb = rb.RegisterTypeMapEntry(bsontype.Array, reflect.TypeOf([]interface{}{}))
	rb = rb.RegisterTypeMapEntry(bsontype.DateTime, reflect.TypeOf(time.Time{}))
	return rb.Build()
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
		y, _ := v2.(float64)
		if x == y {
			return 0
		} else if x > y {
			return +1
		} else {
			return -1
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
		return compare(x.DisplayValue, y.DisplayValue)
	default:
		return 0
	}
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

const (
	// a singleton type bucket has following elements at corresponding index
	BucketValue BucketIndex = 0 // the value for the bucket
	BucketSFreq BucketIndex = 1 // the cumulative frequency for the value

	// a equi-height type bucket has following elements at corresponding index
	BucketLower BucketIndex = 0 // the lower inclusive value for the bucket
	BucketUpper BucketIndex = 1 // the upper inclusive value for the bucket
	BucketEFreq BucketIndex = 2 // the cumulative frequency for the value
	BucketDist  BucketIndex = 3 // the number of distinct values in the range from the bucket lower value to its upper value
)

type Histogram struct {
	Buckets      []Bucket  `json:"buckets"`
	NullValues   float64   `json:"null-values"`
	LastUpdated  time.Time `json:"last-updated"`
	SamplingRate float64   `json:"sampling-rate"`
	Type         string    `json:"histogram-type"`
	LastRowCount int       `json:"row_count"`
}

type Bucket []interface{}

type BucketIndex int
