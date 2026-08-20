package fdb

import (
	"bytes"
	"encoding/binary"
)

var (
	baseInfoPrefix    = []byte("\x01\x00")
	basePkeyPrefix    = []byte("\x01\x01")
	baseVersionPrefix = []byte("\x01\x02")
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

/*
func makeBaseVersionKey(pkey uint32) []byte {
	var buf []byte
	buf = append(buf, baseVersionPrefix...)
	buf = binary.LittleEndian.AppendUint32(buf, pkey)
	return buf
}
*/

func (base *KVBase) makeDataKey(key []byte) []byte {
	var buf []byte
	buf = append(buf, base.dataPrefix...)
	buf = append(buf, key...)
	return buf
}

func (base *KVBase) trimDataKey(key []byte) []byte {
	return bytes.TrimPrefix(key, base.dataPrefix)
}
