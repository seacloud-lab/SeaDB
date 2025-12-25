package execute

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"

	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var (
	sortBufferDir string
)

// Operator is the interface that wraps operator methods
type Operator interface {
	// Output returns the output channel of the operator. This is used to chain operators' input and output together.
	Output() chan sqltypes.SQLRow
	// SetInput sets the channel for the ith input
	SetInput(i int, c <-chan sqltypes.SQLRow)
	// Start make the operator start processing data
	Start()
	// Error returns execution error of the operator. If no error happened, it returns nil.
	// This is used to check whether execution succeeded after the overall execution plan is finished.
	Error() error
}

func writeRow(ctx context.Context, output chan<- sqltypes.SQLRow, row sqltypes.SQLRow) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case output <- row:
		return nil
	}
}

type basicOperator struct {
	ctx context.Context
	wg  *sync.WaitGroup
	err error

	input  <-chan sqltypes.SQLRow
	output chan sqltypes.SQLRow
}

func (op *basicOperator) initBasicOperator(ctx context.Context, wg *sync.WaitGroup) {
	op.ctx = ctx
	op.wg = wg
	op.output = make(chan sqltypes.SQLRow, chanBufSize)
}

func (op *basicOperator) SetInput(i int, c <-chan sqltypes.SQLRow) {
	op.input = c
}

func (op *basicOperator) Output() chan sqltypes.SQLRow {
	return op.output
}

func (op *basicOperator) Error() error {
	return op.err
}

func (op *basicOperator) close(name string) {
	if err := recover(); err != nil {
		op.err = fmt.Errorf("%s crashed: %v\n%s", name, err, debug.Stack())
	}
	close(op.output)
	op.wg.Done()
}

func (op *basicOperator) readRow(input <-chan sqltypes.SQLRow) (sqltypes.SQLRow, error) {
	select {
	case <-op.ctx.Done():
		return nil, op.ctx.Err()
	case row := <-input:
		return row, nil
	}
}

func (op *basicOperator) writeRow(row sqltypes.SQLRow) error {
	select {
	case <-op.ctx.Done():
		return op.ctx.Err()
	case op.output <- row:
		return nil
	}
}

func (op *basicOperator) satisfy(condition ast.ExprNode, row sqltypes.SQLRow) bool {
	if condition == nil {
		return true
	}
	kind, val, err := condition.Eval(row)
	if err != nil {
		return false
	}
	switch kind {
	case sqltypes.KindFloat64:
		if val, _ := val.(float64); val == 0 {
			return false
		}
	case sqltypes.KindFloat32:
		if val, _ := val.(float32); val == 0 {
			return false
		}
	case sqltypes.KindInt:
		if val, _ := val.(int64); val == 0 {
			return false
		}
	case sqltypes.KindBool:
		if val, _ := val.(bool); !val {
			return false
		}
	default:
		return false
	}
	return true
}

type inputIterator struct {
	ctx   context.Context
	input <-chan sqltypes.SQLRow
	item  sqltypes.SQLRow
	err   error
}

func newInputIterator(ctx context.Context, input <-chan sqltypes.SQLRow) *inputIterator {
	return &inputIterator{ctx: ctx, input: input}
}

func (it *inputIterator) Next() {
	if it.err != nil {
		return
	}
	select {
	case <-it.ctx.Done():
		it.item = nil
		it.err = it.ctx.Err()
	case it.item = <-it.input:
	}
}

func (it *inputIterator) Item() sqltypes.SQLRow {
	return it.item
}

func (it *inputIterator) Error() error {
	return it.err
}

// fifoBuffer is a buffer that stores rows in a first-in-first-out manner.
// Example usage:
//
//	fb := newFifoBuffer(100)
//	fb.Push(row1)
//	fb.Push(row2)
//	fb.Rewind()
//	row1 := fb.Pop()
//	row2 := fb.Pop()
//	fb.Close()
type fifoBuffer struct {
	buf     []sqltypes.SQLRow
	head    int
	size    int
	maxSize int

	external struct {
		err    error
		file   *os.File
		reader *bufio.Reader
		writer *bufio.Writer
		atEnd  bool
	}

	descriptors map[int]protoreflect.MessageDescriptor
}

func newFifoBuffer(maxSize int) *fifoBuffer {
	return &fifoBuffer{maxSize: maxSize,
		descriptors: make(map[int]protoreflect.MessageDescriptor),
	}
}

func (fb *fifoBuffer) Close() {
	if fb.external.file != nil {
		fb.external.file.Close()
		os.Remove(fb.external.file.Name())
		fb.external.file = nil
	}
}

func (fb *fifoBuffer) Push(row sqltypes.SQLRow) error {
	fb.buf = append(fb.buf, row)
	fb.size += row.Size()
	return fb.flush(false)
}

func (fb *fifoBuffer) Pop() (sqltypes.SQLRow, error) {
	if fb.external.file != nil {
		return fb.fetch()
	}
	if fb.head < len(fb.buf) {
		row := fb.buf[fb.head]
		fb.head++
		return row, nil
	}
	return nil, nil
}

func (fb *fifoBuffer) Rewind() error {
	if fb.external.file != nil {
		fb.flush(true)
		fb.seek(io.SeekStart)
	} else {
		fb.head = 0
	}
	return fb.external.err
}

func (fb *fifoBuffer) Error() error {
	return fb.external.err
}

func (fb *fifoBuffer) flush(force bool) error {
	if !force && fb.size < fb.maxSize {
		return nil
	}
	if fb.external.err != nil {
		fb.buf = nil
		fb.size = 0
		return fb.external.err
	}

	if fb.external.file == nil {
		name := filepath.Join(sortBufferDir, uuid.New().String()+".fb")
		file, err := os.Create(name)
		if err != nil {
			fb.external.err = fmt.Errorf("failed to create external file: %w", err)
			return fb.external.err
		}
		fb.external.file = file
		fb.external.reader = bufio.NewReader(file)
		fb.external.writer = bufio.NewWriter(file)
		fb.external.atEnd = true
	}

	if !fb.external.atEnd {
		if err := fb.seek(io.SeekEnd); err != nil {
			return err
		}
	}

	for _, row := range fb.buf {
		err := writeSQLRow(fb.descriptors, fb.external.writer, row)
		if err != nil {
			fb.external.err = fmt.Errorf("failed to write sqlrow: %w", err)
			return fb.external.err
		}
	}

	if force {
		err := fb.external.writer.Flush()
		if err != nil {
			fb.external.err = fmt.Errorf("failed to flush external file: %w", err)
			return fb.external.err
		}
	}

	fb.buf = nil
	fb.size = 0
	return nil
}

func (fb *fifoBuffer) fetch() (sqltypes.SQLRow, error) {
	if fb.external.err != nil {
		return nil, fb.external.err
	}

	row, err := readSQLRow(fb.descriptors, fb.external.reader)
	if err != nil && !errors.Is(err, io.EOF) {
		fb.external.err = fmt.Errorf("failed to read sqlrow: %w", err)
		return nil, fb.external.err
	}

	return row, nil
}

func (fb *fifoBuffer) seek(whence int) error {
	if fb.external.err != nil {
		return fb.external.err
	}

	_, err := fb.external.file.Seek(0, whence)
	if err != nil {
		fb.external.err = fmt.Errorf("failed to seek: %w", err)
		return fb.external.err
	}
	fb.external.reader.Reset(fb.external.file)
	fb.external.writer.Reset(fb.external.file)
	fb.external.atEnd = whence == io.SeekEnd
	return nil
}

type bufferController struct {
	rc          rowComparator
	buf         []sqltypes.SQLRow
	heap        []*externalRows
	bufSize     int
	descriptors map[int]protoreflect.MessageDescriptor
}

type rowComparator interface {
	less(r1, r2 sqltypes.SQLRow) bool
}

type externalRows struct {
	file   *os.File
	reader *bufio.Reader
	count  int
	row    sqltypes.SQLRow
}

func newBufferController(rc rowComparator) *bufferController {
	return &bufferController{rc: rc,
		descriptors: make(map[int]protoreflect.MessageDescriptor),
	}
}

func (bc *bufferController) Close() {
	for _, item := range bc.heap {
		item.file.Close()
		os.Remove(item.file.Name())
	}
}

func (bc *bufferController) AppendBuffer(row sqltypes.SQLRow) {
	bc.buf = append(bc.buf, row)
	bc.bufSize += row.Size()
}

func (bc *bufferController) SortBuffer(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	sort.Slice(bc.buf, func(i, j int) bool {
		return bc.rc.less(bc.buf[i], bc.buf[j])
	})

	return nil
}

func (bc *bufferController) SwapOut() error {
	if len(bc.buf) == 0 {
		return nil
	}

	file, err := os.Create(filepath.Join(
		sortBufferDir, uuid.New().String()+".st",
	))
	if err != nil {
		return fmt.Errorf("failed to swap out: %w", err)
	}
	bc.heap = append(bc.heap, &externalRows{file: file})

	b := make([]byte, 8)
	w := bufio.NewWriter(file)
	binary.BigEndian.PutUint64(b, uint64(len(bc.buf)))
	if _, err = w.Write(b); err != nil {
		return fmt.Errorf("failed to swap out: %w", err)
	}
	for _, row := range bc.buf {
		if err = writeSQLRow(bc.descriptors, w, row); err != nil {
			return fmt.Errorf("failed to write sqlrow: %w", err)
		}
	}
	if err = w.Flush(); err != nil {
		return fmt.Errorf("failed to swap out: %w", err)
	}
	bc.buf = bc.buf[:0]
	bc.bufSize = 0

	return nil
}

func (bc *bufferController) Len() int {
	return len(bc.heap)
}

func (bc *bufferController) Swap(i, j int) {
	bc.heap[i], bc.heap[j] = bc.heap[j], bc.heap[i]
}

func (bc *bufferController) Less(i, j int) bool {
	return bc.rc.less(bc.heap[i].row, bc.heap[j].row)
}

func (bc *bufferController) Push(x interface{}) {
	// needed to fit heap.Interface, but won't be called
}

func (bc *bufferController) Pop() interface{} {
	bc.heap = bc.heap[:len(bc.heap)-1]
	return nil
}

func (bc *bufferController) InitHeap() error {
	var err error
	b := make([]byte, 8)
	for _, item := range bc.heap {
		if _, err := item.file.Seek(0, io.SeekStart); err != nil {
			return fmt.Errorf("failed to init heap: %w", err)
		}
		item.reader = bufio.NewReader(item.file)
		if _, err := io.ReadFull(item.reader, b); err != nil {
			return fmt.Errorf("failed to init heap: %w", err)
		}
		item.count = int(binary.BigEndian.Uint64(b))
		item.row, err = readSQLRow(bc.descriptors, item.reader)
		if err != nil {
			return fmt.Errorf("failed to read sqlrow: %w", err)
		}
		item.count--
	}
	heap.Init(bc)
	return nil
}

func (bc *bufferController) PopHeap() (sqltypes.SQLRow, error) {
	if len(bc.heap) == 0 {
		return nil, nil
	}
	row := bc.heap[0].row
	if bc.heap[0].count == 0 {
		bc.heap[0].file.Close()
		os.Remove(bc.heap[0].file.Name())
		heap.Pop(bc)
		return row, nil
	}

	var err error
	bc.heap[0].row, err = readSQLRow(bc.descriptors, bc.heap[0].reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read sqlrow: %w", err)
	}
	bc.heap[0].count--

	heap.Fix(bc, 0)
	return row, nil
}

func writeSQLRow(descriptors map[int]protoreflect.MessageDescriptor, w io.Writer, row sqltypes.SQLRow) error {
	if kvRow, ok := row.(*sqltypes.KVRow); ok {
		kvRow.FillDescriptors(descriptors)
	} else if jointRow, ok := row.(*sqltypes.JointRow); ok {
		jointRow.FillDescriptors(descriptors)
	}
	data, err := sqltypes.MarshalSQLRow(nil, row)
	if err != nil {
		return fmt.Errorf("failed to marshal sqlrow: %w", err)
	}
	err = binary.Write(w, binary.LittleEndian, uint64(len(data)))
	if err != nil {
		return fmt.Errorf("failed to write length: %w", err)
	}
	_, err = w.Write(data)
	if err != nil {
		return fmt.Errorf("failed to write data: %w", err)
	}
	return nil
}

func readSQLRow(descriptors map[int]protoreflect.MessageDescriptor, r io.Reader) (sqltypes.SQLRow, error) {
	var length uint64
	err := binary.Read(r, binary.LittleEndian, &length)
	if err != nil {
		return nil, fmt.Errorf("failed to read length: %w", err)
	}
	data := make([]byte, length)
	_, err = io.ReadFull(r, data)
	if err != nil {
		return nil, fmt.Errorf("failed to read data: %w", err)
	}
	row, err := sqltypes.UnmarshalSQLRow(descriptors, data)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal sqlrow: %w", err)
	}
	return row, nil
}

func backgroundSortBufferDirGC() {
	defer backgroundSortBufferDirGCCloser.Done()
	ticker := time.NewTicker(time.Hour)
	for {
		select {
		case <-ticker.C:
		case <-backgroundSortBufferDirGCCloser.HasBeenClosed():
			ticker.Stop()
			return
		}

		entries, err := os.ReadDir(sortBufferDir)
		if err != nil {
			log.Error("external buffering dir GC error: ", err)
		}
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				log.Error("external buffering dir GC error: ", err)
				continue
			}
			if time.Since(info.ModTime()) < 24*time.Hour {
				continue
			}
			err = os.Remove(filepath.Join(sortBufferDir, entry.Name()))
			if err != nil {
				log.Error("external buffering dir GC error: ", err)
			}
		}
	}
}
