package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
	"sync"
	"time"
)

type FanInAggregator struct {
	name       string
	inputChans []<-chan domain.Price
	outputCh   chan domain.Price
	wg         sync.WaitGroup
}

func NewFanInAggregator(name string, inputChans []<-chan domain.Price, bufferSize int) *FanInAggregator {
	return &FanInAggregator{
		name:       name,
		inputChans: inputChans,
		outputCh:   make(chan domain.Price, bufferSize),
	}
}

func (fa *FanInAggregator) Start(ctx context.Context) {
	slog.Debug("FanIn aggregator starting", "aggregator", fa.name, "input_channels_count", len(fa.inputChans))

	for i, ch := range fa.inputChans {
		fa.wg.Add(1)
		go fa.multiplex(ctx, ch, i+1)
	}

	go func() {
		fa.wg.Wait()
		close(fa.outputCh)
		slog.Debug("FanIn aggregator output channel closed", "aggregator", fa.name)
	}()
}

func (fa *FanInAggregator) multiplex(ctx context.Context, inputCh <-chan domain.Price, id int) {
	defer fa.wg.Done()
	slog.Debug("FanIn multiplexer started", "aggregator", fa.name, "input_channel_id", id)

	for {
		select {
		case <-ctx.Done():
			slog.Debug("FanIn multiplexer stopping", "aggregator", fa.name, "input_channel_id", id)
			return
		case price, ok := <-inputCh:
			if !ok {
				slog.Debug("FanIn multiplexer stopping, input channel closed", "aggregator", fa.name, "input_channel_id", id)
				return
			}

			select {
			case fa.outputCh <- price:
				// Successfully sent
			case <-ctx.Done():
				slog.Debug("FanIn multiplexer stopping during output send", "aggregator", fa.name, "input_channel_id", id)
				return
			case <-time.After(100 * time.Millisecond):
				slog.Warn("FanIn output channel blocked, system may be overloaded",
					"aggregator", fa.name,
					"input_channel_id", id,
					"symbol", price.Symbol)
			}
		}
	}
}

func (fa *FanInAggregator) GetOutputChannel() <-chan domain.Price {
	return fa.outputCh
}
