package auth

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"

	"golang.org/x/crypto/argon2"
)

const (
	algoPrefix = "ARGON2ID"
)

var (
	defaultArgon2Codec = &Argon2Codec{Time: 4, Memory: 102400, Threads: 2, KeyLen: 32, SaltLen: 16}
)

type CryptoCodec interface {
	Encode([]byte, []byte) string
	Format() string
}

type Argon2Codec struct {
	Time    uint32
	Memory  uint32
	Threads uint8
	KeyLen  uint32
	SaltLen uint32
}

func (codec *Argon2Codec) Encode(data, salt []byte) string {
	key := argon2.IDKey(data, salt, codec.Time, codec.Memory, codec.Threads, codec.KeyLen)
	hash := base64.RawStdEncoding.EncodeToString(key)

	return hash
}

func (codec *Argon2Codec) Format() string {
	return fmt.Sprintf("%s$%d,%d,%d,%d,%d", algoPrefix, codec.Time, codec.Memory, codec.Threads, codec.KeyLen, codec.SaltLen)
}

func hashPassword(password string, codec CryptoCodec) (string, error) {
	argon2Codec, ok := codec.(*Argon2Codec)
	if !ok {
		return "", errors.New("unsupported crypto codec")
	}
	salt, err := randomBytes(argon2Codec.SaltLen)
	if err != nil {
		return "", err
	}
	encoded := codec.Encode([]byte(password), salt)
	return fmt.Sprintf("%s$%s$%s", codec.Format(), base64.RawStdEncoding.EncodeToString(salt), encoded), nil
}

func randomBytes(size uint32) ([]byte, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return buf, nil
}
