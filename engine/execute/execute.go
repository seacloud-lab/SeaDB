package execute

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"github.com/seafileltd/sea-db/engine/sqltypes"

	"github.com/bytedance/sonic"
	"github.com/dgraph-io/ristretto/z"
)

const (
	vectorizedFetchRows int = 50

	outputBufSize = 8 << 10
)

var backgroundSortBufferDirGCCloser *z.Closer
var (
	SortBufferThreshold = 16 << 20
)

// Init inits sql configure from dtable config file.
// configPath: represents dtable config path.
func Init(dataDir string) error {
	sortBufferDir = filepath.Join(dataDir, "tmp")
	os.MkdirAll(sortBufferDir, os.ModeDir|os.ModePerm)

	backgroundSortBufferDirGCCloser = z.NewCloser(1)
	go backgroundSortBufferDirGC()

	return nil
}

func Shutdown() {
	backgroundSortBufferDirGCCloser.SignalAndWait()
}

// ExecPlanNode represents the node of exec plan.
type ExecPlanNode struct {
	Op       Operator
	Children []*ExecPlanNode
	MemSize  int64
}

func Execute(plan *ExecPlanNode) ([]byte, error) {
	if plan == nil {
		return nil, fmt.Errorf("execute plan is empty")
	}

	setInput(plan)

	switch x := plan.Op.(type) {
	case *SelectOp:
		var buf bytes.Buffer
		// Preallocate 8KB to avoid repeated allocations during Write.
		buf.Grow(outputBufSize)
		err := x.WriteJSON(&buf)
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil

	case *ResultOp:
		var rows []sqltypes.SQLRow
		it := plan.Op.Output()
		for row := range it.Range() {
			rows = append(rows, row)
		}
		if it.Error() != nil {
			return nil, it.Error()
		}
		data, err := sonic.Marshal(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal rows to json: %w", err)
		}
		return data, nil

	default:
		it := plan.Op.Output()
		for range it.Range() {
		}
		if it.Error() != nil {
			return nil, it.Error()
		}
		return nil, nil
	}
}

func setInput(plan *ExecPlanNode) {
	for i, child := range plan.Children {
		setInput(child)
		plan.Op.SetInput(i, child.Op.Output())
	}
}
