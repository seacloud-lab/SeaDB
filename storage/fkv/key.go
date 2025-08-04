package fkv

import (
	"bytes"
	"encoding/binary"
)

func makeBaseInfoKey(baseID string) []byte {
	return []byte("\x01\x00" + baseID)
}

func makeBasePkeyKey(pkey uint32) []byte {
	return binary.LittleEndian.AppendUint32([]byte("\x01\x01"), pkey)
}

func makeBaseVersionKey(pkey uint32) []byte {
	return binary.LittleEndian.AppendUint32([]byte("\x01\x02"), pkey)
}

func (fkv *FKV) makeDataKey(key []byte) []byte {
	return append(fkv.dataPrefix, key...)
}

func (fkv *FKV) trimDataKey(key []byte) []byte {
	return bytes.TrimPrefix(key, fkv.dataPrefix)
}
