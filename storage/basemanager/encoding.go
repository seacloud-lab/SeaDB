package basemanager

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

func encodeBoolValue(w *bytes.Buffer, b bool) {
	if b {
		w.WriteByte('\x01')
	} else {
		w.WriteByte('\x00')
	}
}

func decodeBoolValue(r *bytes.Reader) (bool, error) {
	if buf, err := r.ReadByte(); err != nil {
		return false, fmt.Errorf("bool value index corrupted")
	} else if buf == '\x00' {
		return false, nil
	} else {
		return true, nil
	}
}

func encodeTimeValue(w *bytes.Buffer, t time.Time) {
	buf := make([]byte, 8)
	dt := primitive.NewDateTimeFromTime(t)
	binary.BigEndian.PutUint64(buf, uint64(dt))
	buf[0] ^= 128
	w.Write(buf)
}

func decodeTimeValue(r *bytes.Reader) (time.Time, error) {
	buf := make([]byte, 8)
	if n, _ := r.Read(buf); n != len(buf) {
		return time.Time{}, fmt.Errorf("time value index corrupted")
	}
	buf[0] ^= 128
	x := binary.BigEndian.Uint64(buf)
	return primitive.DateTime(x).Time(), nil
}

func encodeFloatValue(w *bytes.Buffer, n float64) {
	buf := make([]byte, 8)
	x := math.Float64bits(n)
	binary.BigEndian.PutUint64(buf, x)
	if n == 0 {
		buf[0], buf[1] = 128, 0
		buf[2], buf[3] = 0, 0
	}
	if buf[0]&128 != 0 {
		for i := 0; i < 8; i++ {
			buf[i] ^= 255
		}
	} else {
		x += uint64(1)<<63 | uint64(1)<<52
		binary.BigEndian.PutUint64(buf, x)
	}
	w.Write(buf)
}

func decodeFloatValue(r *bytes.Reader) (float64, error) {
	buf := make([]byte, 8)
	if n, _ := r.Read(buf); n != len(buf) {
		return 0, fmt.Errorf("float value index corrupted")
	}
	var x uint64
	if buf[0]&128 == 0 {
		for i := 0; i < 8; i++ {
			buf[i] ^= 255
		}
		x = binary.BigEndian.Uint64(buf)
	} else {
		x = binary.BigEndian.Uint64(buf)
		x -= uint64(1)<<63 | uint64(1)<<52
	}
	n := math.Float64frombits(x)
	if n == 0 {
		n = 0 // turn -0 to 0
	}
	return n, nil
}

func encodeIntValue(w *bytes.Buffer, v int64) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(v))
	buf[0] ^= 128
	w.Write(buf)
}

func decodeIntValue(r *bytes.Reader) (int64, error) {
	buf := make([]byte, 8)
	if n, _ := r.Read(buf); n != len(buf) {
		return 0, fmt.Errorf("int64 value index corrupted")
	}
	buf[0] ^= 128
	x := binary.BigEndian.Uint64(buf)
	return int64(x), nil
}

func encodeStringValue(w *bytes.Buffer, s string, forSeek bool) {
	nBlock := (len(s) + 7) / 8
	if nBlock == 0 {
		nBlock = 1
	}
	buf := make([]byte, nBlock*9)
	for i, j := 0, 0; i < len(s); i, j = i+1, j+1 {
		buf[j] = s[i]
		if (i+1)%8 == 0 {
			j++
			buf[j] = '\x09'
		}
	}
	if forSeek {
		n := len(s) + (nBlock - 1)
		buf = buf[:n]
	} else {
		n := len(s) - (nBlock-1)*8
		buf[len(buf)-1] = byte('\x00' + n)
	}
	w.Write(buf)
}

func decodeStringValue(r *bytes.Reader) (string, error) {
	buf := make([]byte, 9)
	str := new(bytes.Buffer)
	for {
		if n, _ := r.Read(buf); n != len(buf) {
			return "", fmt.Errorf("string value index corrupted")
		}
		str.Write(buf[:8])
		if buf[8] != '\x09' {
			break
		}
	}
	if buf[8] > '\x08' {
		return "", fmt.Errorf("string value index corrupted")
	}
	n := str.Len() - int('\x08'-buf[8])
	return string(str.Bytes()[:n]), nil
}
