package worker_pool

import (
	"context"
	"errors"
	"runtime/debug"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	ErrQueueOverflow = errors.New("failed to enqueue task: queue is full")
)

type Task interface{}

type TaskHandler func(ctx context.Context, task Task) error

// EnqueueChecker used to check repeated tasks before enqueuing
type EnqueueChecker func(task Task) error

type WorkerPool struct {
	handler        TaskHandler
	enqueueChecker EnqueueChecker
	queue          chan Task
	*z.Closer
}

func NewWorkerPool(size int, handler TaskHandler, enqueueChecker EnqueueChecker) *WorkerPool {
	pool := new(WorkerPool)
	pool.handler = handler
	pool.enqueueChecker = enqueueChecker
	pool.queue = make(chan Task, 256)
	pool.Closer = z.NewCloser(size)
	for i := 0; i < size; i++ {
		go pool.run()
	}
	return pool
}

func (pool *WorkerPool) Enqueue(task Task) error {
	if pool.enqueueChecker != nil {
		err := pool.enqueueChecker(task)
		if err != nil {
			return err
		}
	}

	select {
	case pool.queue <- task:
		return nil
	default:
		return ErrQueueOverflow
	}
}

func (pool *WorkerPool) Shutdown() {
	pool.Closer.SignalAndWait()
}

func (pool *WorkerPool) run() {
	defer pool.Closer.Done()
	for {
		select {
		case task, ok := <-pool.queue:
			if !ok {
				return
			}
			err := pool.handle(task)
			if errors.Is(err, context.Canceled) {
				return
			}
		case <-pool.Closer.HasBeenClosed():
			return
		}
	}
}

func (pool *WorkerPool) handle(task Task) error {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("task failed: %v\n%s", err, debug.Stack())
		}
	}()
	err := pool.handler(pool.Closer.Ctx(), task)
	if err != nil {
		log.Errorf("task failed: %v", err)
	}
	return err
}
