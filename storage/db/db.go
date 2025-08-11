package db

type BatchWriter interface {
	Set(key, val []byte) error
	Delete(key []byte) error
	SetSyncPoint()
	Buffered() int
	Flush() error
}

type Sequence interface {
	Release()
	Next() (uint64, error)
}

type Iterator interface {
	Item() Item

	Valid() bool

	ValidForPrefix(prefix []byte) bool

	Close()

	Next()

	Seek(key []byte)
}

type Item interface {
	Key() []byte

	KeyCopy(dst []byte) []byte

	ValueCopy([]byte) ([]byte, error)
}
