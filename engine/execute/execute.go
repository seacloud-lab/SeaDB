package execute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/seafileltd/sea-db/engine/sqltypes"

	"github.com/dgraph-io/ristretto/z"
)

const (
	chanBufSize = 10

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

// Execute executes all operator.
func Execute(plan *ExecPlanNode) (Operator, error) {
	if plan == nil {
		return nil, fmt.Errorf("execute plan is empty")
	}

	for i, child := range plan.Children {
		if _, err := Execute(child); err != nil {
			return nil, err
		}
		plan.Op.SetInput(i, child.Op.Output())
	}

	plan.Op.Start()

	return plan.Op, nil
}

// Output gets all output rows in JSON format.
func Output(op Operator) ([]byte, error) {
	var buf bytes.Buffer

	// Preallocate 8KB to avoid repeated allocations during Write.
	buf.Grow(outputBufSize)

	switch x := op.(type) {
	case *SelectOp:
		x.WriteJSON(&buf)
	case *ResultOp:
		var rows []sqltypes.SQLRow
		for row := range op.Output() {
			rows = append(rows, row)
		}
		data, err := json.Marshal(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal rows to json: %w", err)
		}
		buf.Write(data)
	default:
		return nil, fmt.Errorf("invalid final operator %T", op)
	}

	return buf.Bytes(), nil
}

// Error returns the error occurred during operator executing. It should be
// called after wg.Wait() returned.
// reqCtx should be the same one that passed to optimizer, which is created by
// reqIDMiddleware.
func Error(reqCtx context.Context, plan *ExecPlanNode) error {
	// The context.Canceled error will be returned by operator in two cases:
	//
	// 1. The LIMIT is reached and the inner context (derived from reqCtx in
	//    optimizer.NewQueryContext) is canceled.
	// 2. The query is canceled by user. In this case the reqCtx was canceled.
	//
	// Only in case 2, the context.Canceled error will be returned. Thus, we
	// ignore the context.Canceled error returned by operator, and check the
	// reqCtx explicitly.

	for _, child := range plan.Children {
		err := Error(reqCtx, child)
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}

	err := plan.Op.Error()
	if err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	select {
	case <-reqCtx.Done():
		return reqCtx.Err()
	default:
		return nil
	}
}

type DcBaseCloser interface {
	IsDcBaseClosed() bool
}

// dtable-server API may take long to respond, and we don't want to block other goroutines from updating the base.
// So the executor may close this dcBase prematurely, and we provide this func to detect this situation.
func IsDcBaseClosed(plan *ExecPlanNode) bool {
	if plan == nil {
		return false
	}
	if op, ok := plan.Op.(DcBaseCloser); ok {
		return op.IsDcBaseClosed()
	}

	for _, child := range plan.Children {
		if IsDcBaseClosed(child) {
			return true
		}
	}

	return false
}
