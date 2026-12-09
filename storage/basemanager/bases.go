package basemanager

import "fmt"

// Bases holds base handles for a single operation. SQL callers populate it
// with authorized bases before planning.
type Bases struct {
	KV          map[string]*Base
	openMissing bool
}

func NewBases() *Bases {
	return &Bases{KV: make(map[string]*Base)}
}

func NewLinkBases() *Bases {
	bases := NewBases()
	bases.openMissing = true
	return bases
}

func (bases *Bases) linkedBase(id string) (*Base, error) {
	if base := bases.KV[id]; base != nil {
		return base, nil
	}

	if !bases.openMissing {
		return nil, ErrBaseNotExist
	}

	base, err := GetBase(id, false)
	if err != nil {
		return nil, fmt.Errorf("failed to open linked base %s: %w", id, err)
	}
	bases.KV[id] = base

	return base, nil
}

// Close releases the handles in the collection.
func (bases *Bases) Close() {
	if bases == nil {
		return
	}

	for id, base := range bases.KV {
		if base != nil {
			base.Close()
		}
		delete(bases.KV, id)
	}
}
