package fkv

import (
	"bytes"
	"encoding/binary"
)

var (
	baseInfoPrefix    = trimCapacity([]byte("\x01\x00"))
	basePkeyPrefix    = trimCapacity([]byte("\x01\x01"))
	baseVersionPrefix = trimCapacity([]byte("\x01\x02"))
)

func makeBaseInfoKey(baseID string) []byte {
	return append(baseInfoPrefix, baseID...)
}

func makeBasePkeyKey(pkey uint32) []byte {
	return binary.LittleEndian.AppendUint32(basePkeyPrefix, pkey)
}

func makeBaseVersionKey(pkey uint32) []byte {
	return binary.LittleEndian.AppendUint32(baseVersionPrefix, pkey)
}

func (fkv *FKV) makeDataKey(key []byte) []byte {
	return append(fkv.dataPrefix, key...)
}

func (fkv *FKV) trimDataKey(key []byte) []byte {
	return bytes.TrimPrefix(key, fkv.dataPrefix)
}
