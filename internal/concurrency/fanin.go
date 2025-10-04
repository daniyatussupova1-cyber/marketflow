package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
	"sync"
)

// FanInAggregator собирает данные из нескольких входных каналов в один выходной канал.
type FanInAggregator struct {
	name       string                // Имя агрегатора, например, "GlobalAggregator"
	inputChans []<-chan domain.Price // Каналы, из которых мы получаем данные
	outputCh   chan domain.Price     // Единый выходной канал для агрегированных данных
	wg         sync.WaitGroup        // Для ожидания завершения всех входных горутин
}

// NewFanInAggregator создает новый экземпляр FanInAggregator.
// inputChans - это список каналов, из которых будут считываться данные.
// bufferSize - размер буфера для выходного канала.
func NewFanInAggregator(name string, inputChans []<-chan domain.Price, bufferSize int) *FanInAggregator {
	return &FanInAggregator{
		name:       name,
		inputChans: inputChans,
		outputCh:   make(chan domain.Price, bufferSize),
	}
}

// Start запускает агрегатор в отдельной горутине.
// Контекст используется для graceful shutdown.
func (fa *FanInAggregator) Start(ctx context.Context) {
	slog.Info("FanIn aggregator starting", "aggregator", fa.name, "input_channels_count", len(fa.inputChans))

	// Запускаем отдельную горутину для каждого входного канала
	for i, ch := range fa.inputChans {
		fa.wg.Add(1)
		go fa.multiplex(ctx, ch, i+1)
	}

	// Запускаем горутину, которая будет ждать завершения всех входных горутин,
	// а затем закроет общий выходной канал.
	go func() {
		fa.wg.Wait() // Ждем, пока все multiplex-горутины завершатся
		close(fa.outputCh)
		slog.Info("FanIn aggregator output channel closed", "aggregator", fa.name)
	}()
}

// multiplex считывает данные из одного входного канала и отправляет их в общий выходной канал.
func (fa *FanInAggregator) multiplex(ctx context.Context, inputCh <-chan domain.Price, id int) {
	defer fa.wg.Done()
	slog.Debug("FanIn multiplexer started", "aggregator", fa.name, "input_channel_id", id)

	for {
		select {
		case <-ctx.Done():
			slog.Debug("FanIn multiplexer stopping", "aggregator", fa.name, "input_channel_id", id, "reason", ctx.Err())
			return
		case price, ok := <-inputCh:
			if !ok {
				slog.Debug("FanIn multiplexer stopping, input channel closed", "aggregator", fa.name, "input_channel_id", id)
				return // Входной канал закрыт, эта горутина завершает работу
			}
			select {
			case fa.outputCh <- price:
				// Успешно отправлено
			case <-ctx.Done(): // Проверяем контекст еще раз на случай, если outputCh был заблокирован
				slog.Debug("FanIn multiplexer stopping during output send", "aggregator", fa.name, "input_channel_id", id)
				return
			default:
				// Если выходной канал заблокирован, логируем и, возможно, пропускаем.
				// Важно: если потеря данных недопустима, нужно убрать 'default'
				slog.Warn("FanIn output channel full, dropping price",
					"aggregator", fa.name,
					"input_channel_id", id,
					"symbol", price.Symbol,
				)
			}
		}
	}
}

// GetOutputChannel возвращает канал, из которого можно читать агрегированные данные.
func (fa *FanInAggregator) GetOutputChannel() <-chan domain.Price {
	return fa.outputCh
}
