package driver

import (
	"errors"

	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrBaseNotFound = errors.New("base not found")
	ErrBaseExists   = errors.New("base exists")
)

type Driver interface {
	Start() error
	Stop()

	CreateBase(string, *TemplateInfo) (KVBase, error)
	OpenBase(string) (KVBase, error)
	DropBase(string) error

	ListBases() ([]string, error)
	IsTxConflict(error) bool
}

type KVBase interface {
	Close()

	GetTemplateInfo() *TemplateInfo
	SetTemplateVersion(int64) error
	BumpTemplateVersion() error

	NewRTX() (RTX, error)
	NewWTX() (WTX, error)
	NewBatch() Batch
	NewSequence([]byte) (Sequence, error)

	Add([]byte, int64) error
	Size() (int64, error)

	UpdateBaseID(newBaseID string) error
}

type RTX interface {
	Close()
	Commit() error
	CommitIfNeeded(size int) error

	Get(key []byte) ([]byte, bool, error)
	// GetValues retrieves multiple values for the given keys.
	// Missing keys will leave the corresponding value as nil.
	// In practice, keys should be less than 100, as transaction may time out.
	// Also, an error for single key will cause the whole operation to fail.
	GetValues(keys [][]byte) ([][]byte, error)
	// GetPrefixValues retrieves multiple range values for the given prefix keys.
	GetPrefixValues(prefixes [][]byte) ([][][]byte, error)
	Scan(prefix []byte, start []byte, reverse bool) utils.Iter2[[]byte, []byte]

	EstimateSize(prefix []byte) (int64, error)
}

type WTX interface {
	RTX

	Set(key, val []byte)
	Delete(key []byte)
	DeletePrefix(prefix []byte)
	ScanUniqueKey(prefix []byte) ([]byte, bool, error)
}

type Batch interface {
	Close()
	Set(key, val []byte)
	Delete(key []byte)
	Commit() error
	Error() error
}

type Sequence interface {
	Next() (uint64, error)
}

type BaseInfo struct {
	PKey    uint32        `json:"pkey,string"`
	TplInfo *TemplateInfo `json:"template_info,omitempty"`
}

type TemplateInfo struct {
	TemplateBaseID  string `json:"template_base_id"`
	TemplateName    string `json:"template_name"`
	TemplateVersion int64  `json:"template_version"`
	IsTemplate      bool   `json:"is_template"`
}
