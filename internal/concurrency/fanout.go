package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
	"time"
)

type FanOutDistributor struct {
	name        string
	inputCh     <-chan domain.Price
	outputChans []chan domain.Price
}

func NewFanOutDistributor(name string, inputCh <-chan domain.Price, numWorkers int, bufferSize int) *FanOutDistributor {
	outputChans := make([]chan domain.Price, numWorkers)
	for i := 0; i < numWorkers; i++ {
		outputChans[i] = make(chan domain.Price, bufferSize)
	}
	return &FanOutDistributor{
		name:        name,
		inputCh:     inputCh,
		outputChans: outputChans,
	}
}

func (f *FanOutDistributor) Start(ctx context.Context) {
	slog.Info("FanOut distributor started", "distributor", f.name, "output_channels", len(f.outputChans))

	go func() {
		defer func() {
			for _, ch := range f.outputChans {
				close(ch)
			}
			slog.Info("FanOut distributor stopped", "distributor", f.name)
		}()

		workerIdx := 0
		for {
			select {
			case <-ctx.Done():
				return
			case price, ok := <-f.inputCh:
				if !ok {
					slog.Info("Input channel closed, stopping FanOut distributor", "distributor", f.name)
					return
				}

				// Send with timeout to prevent indefinite blocking
				select {
				case f.outputChans[workerIdx] <- price:
					// Successfully sent
				case <-ctx.Done():
					return
				case <-time.After(100 * time.Millisecond):
					slog.Warn("Worker channel blocked, system may be overloaded",
						"distributor", f.name,
						"worker_idx", workerIdx,
						"symbol", price.Symbol)
				}

				workerIdx = (workerIdx + 1) % len(f.outputChans)
			}
		}
	}()
}

func (f *FanOutDistributor) GetOutputChannels() []<-chan domain.Price {
	readOnlyChans := make([]<-chan domain.Price, len(f.outputChans))
	for i, ch := range f.outputChans {
		readOnlyChans[i] = ch
	}
	return readOnlyChans
}
