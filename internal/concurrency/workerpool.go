package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
	"sync"
	"time"
)

type WorkerPool struct {
	name        string
	numWorkers  int
	inputCh     <-chan domain.Price
	outputCh    chan<- domain.Price
	processFunc func(price domain.Price) domain.Price
	wg          sync.WaitGroup
}

func NewWorkerPool(
	name string,
	numWorkers int,
	inputCh <-chan domain.Price,
	outputCh chan<- domain.Price,
	processFunc func(price domain.Price) domain.Price,
) *WorkerPool {
	return &WorkerPool{
		name:        name,
		numWorkers:  numWorkers,
		inputCh:     inputCh,
		outputCh:    outputCh,
		processFunc: processFunc,
	}
}

func (wp *WorkerPool) Start(ctx context.Context) {
	slog.Info("Worker pool starting", "pool", wp.name, "workers", wp.numWorkers)

	for i := 0; i < wp.numWorkers; i++ {
		wp.wg.Add(1)
		go wp.worker(ctx, i+1)
	}

	go func() {
		wp.wg.Wait()
		slog.Info("All workers in pool stopped", "pool", wp.name)
	}()
}

func (wp *WorkerPool) worker(ctx context.Context, id int) {
	defer wp.wg.Done()
	slog.Info("Worker started", "pool", wp.name, "worker_id", id)

	for {
		select {
		case <-ctx.Done():
			slog.Info("Worker stopping", "pool", wp.name, "worker_id", id)
			return
		case price, ok := <-wp.inputCh:
			if !ok {
				slog.Info("Worker stopping, input channel closed", "pool", wp.name, "worker_id", id)
				return
			}

			processedPrice := wp.processFunc(price)

			select {
			case wp.outputCh <- processedPrice:
				// Successfully sent
			case <-ctx.Done():
				slog.Info("Worker stopping during output send", "pool", wp.name, "worker_id", id)
				return
			case <-time.After(100 * time.Millisecond):
				slog.Warn("Output channel blocked in WorkerPool",
					"pool", wp.name,
					"worker_id", id,
					"symbol", processedPrice.Symbol)
			}
		}
	}
}
