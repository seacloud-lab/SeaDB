package execute

import (
	"bytes"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
)

type HashTableIface interface {
	Get(key any) []sqltypes.SQLRow
	Set(key any, row sqltypes.SQLRow)
}

// HashTable is a generic hash table implementation.
// K must be comparable and is used as the map key type.
//
// Each HashTable instance is specialized for one concrete key type,
// such as int64, float64, string, time.Time, etc.
type HashTable[K comparable] struct {
	// encode converts an external `any` key value
	// into the concrete key type K.
	//
	// It acts as a key normalization / encoding function.
	encode func(any) K
	// data stores the actual hash table.
	data map[K][]sqltypes.SQLRow
	// nullDatas stores rows whose join key is NULL.
	nullDatas []sqltypes.SQLRow

	buf *bytes.Buffer
}

// NewHashTable creates a type-specialized HashTable
// according to the given SQL data type.
//
// This design avoids converting all keys into strings,
// which significantly improves performance and reduces
// memory allocations.
func NewHashTable(kind sqltypes.Kind) HashTableIface {
	switch kind {
	case sqltypes.KindFloat64:
		ht := new(HashTable[float64])
		ht.encode = func(value any) float64 {
			v, _ := sqltypes.ToFloat64(value)
			return v
		}
		ht.data = make(map[float64][]sqltypes.SQLRow)
		return ht
	case sqltypes.KindFloat32:
		ht := new(HashTable[float32])
		ht.encode = func(value any) float32 {
			v, _ := sqltypes.ToFloat32(value)
			return v
		}
		ht.data = make(map[float32][]sqltypes.SQLRow)
		return ht
	case sqltypes.KindInt:
		ht := new(HashTable[int64])
		ht.encode = func(value any) int64 {
			v, _ := sqltypes.ToInt64(value)
			return v
		}
		ht.data = make(map[int64][]sqltypes.SQLRow)
		return ht
	case sqltypes.KindString:
		ht := new(HashTable[string])
		ht.encode = func(value any) string {
			v, _ := value.(string)
			return v
		}
		ht.data = make(map[string][]sqltypes.SQLRow)
		return ht
	case sqltypes.KindBool:
		ht := new(HashTable[bool])
		ht.encode = func(value any) bool {
			v, _ := value.(bool)
			return v
		}
		ht.data = make(map[bool][]sqltypes.SQLRow)
		return ht
	case sqltypes.KindTime:
		ht := new(HashTable[time.Time])
		ht.encode = func(value any) time.Time {
			v, _ := sqltypes.GetRealTime(value)
			return v
		}
		ht.data = make(map[time.Time][]sqltypes.SQLRow)
		return ht
	default:
		ht := new(HashTable[string])
		ht.buf = &bytes.Buffer{}
		ht.encode = func(value any) string {
			if c, ok := value.(sqltypes.HashKeyConverter); ok {
				return string(c.EncodeHashKey())
			} else {
				ht.buf.Reset()
				fmt.Fprint(ht.buf, value)
				return ht.buf.String()
			}
		}
		ht.data = make(map[string][]sqltypes.SQLRow)
		return ht
	}
}

func (ht *HashTable[K]) Get(key any) []sqltypes.SQLRow {
	if key == nil {
		return ht.nullDatas
	}
	k := ht.encode(key)
	return ht.data[k]
}

func (ht *HashTable[K]) Set(key any, row sqltypes.SQLRow) {
	if key == nil {
		ht.nullDatas = append(ht.nullDatas, row)
		return
	}

	k := ht.encode(key)
	rows, ok := ht.data[k]
	if !ok {
		rows = []sqltypes.SQLRow{row}
	} else {
		rows = append(rows, row)
	}
	ht.data[k] = rows
}
