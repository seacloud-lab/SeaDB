package pebble

import (
	"bytes"
	"encoding/binary"
)

var (
	baseInfoPrefix = []byte("\x01\x00")
	basePkeyPrefix = []byte("\x01\x01")
)

func makeBaseInfoKey(baseID string) []byte {
	var buf []byte
	buf = append(buf, baseInfoPrefix...)
	buf = append(buf, baseID...)
	return buf
}

func makeBasePkeyKey(pkey uint32) []byte {
	var buf []byte
	buf = append(buf, basePkeyPrefix...)
	buf = binary.LittleEndian.AppendUint32(buf, pkey)
	return buf
}

func (base *KVBase) makeDataKey(key []byte) []byte {
	var buf []byte
	buf = append(buf, base.dataPrefix...)
	buf = append(buf, key...)
	return buf
}

func (base *KVBase) trimDataKey(key []byte) []byte {
	return bytes.TrimPrefix(key, base.dataPrefix)
}

func makeBounds(prefix []byte) ([]byte, []byte) {
	if len(prefix) == 0 {
		return nil, nil
	}

	lower := bytes.Clone(prefix)
	upper := bytes.Clone(prefix)
	upper = strinc(upper)
	return lower, upper
}

func strinc(data []byte) []byte {
	for i := len(data) - 1; i >= 0; i-- {
		if data[i] < 0xFF {
			data[i]++
			return data[:i+1]
		}
	}
	return nil
}
