package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
	"sync"
	// Добавьте импорт time
)

// WorkerPool представляет собой пул горутин (воркеров), которые обрабатывают входящие цены.
type WorkerPool struct {
	name        string // Имя пула, например, "Exchange1-WorkerPool"
	numWorkers  int
	inputCh     <-chan domain.Price
	outputCh    chan<- domain.Price                   // Канал, куда отправляются обработанные цены
	processFunc func(price domain.Price) domain.Price // Функция, выполняющая основную работу
	wg          sync.WaitGroup                        // Для ожидания завершения всех воркеров
}

// NewWorkerPool создает новый экземпляр WorkerPool.
// processFunc - это функция, которая будет выполняться каждым воркером для обработки Price.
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

// Start запускает воркеры пула.
// Контекст используется для graceful shutdown.
func (wp *WorkerPool) Start(ctx context.Context) {
	slog.Info("Worker pool starting", "pool", wp.name, "workers", wp.numWorkers)

	for i := 0; i < wp.numWorkers; i++ {
		wp.wg.Add(1)
		go wp.worker(ctx, i+1) // Запускаем каждую рабочую горутину
	}

	// Горутина для ожидания завершения всех воркеров и закрытия выходного канала.
	go func() {
		wp.wg.Wait()
		slog.Info("All workers in pool stopped. Closing output channel.", "pool", wp.name)
		// Важно: закрывать канал outputCh нужно только здесь, когда все воркеры завершили работу,
		// чтобы получатель знал, что больше данных не будет.
		// Если outputCh используется несколькими пулами, то закрытие должно быть скоординировано
		// (например, в Fan-In Aggregator). Для простоты здесь закрываем, предполагая один источник.
		// Если outputCh общий для нескольких пулов, то его закрытие будет в Fan-In.
		// Пока для демонстрации это будет так.
		// close(wp.outputCh) // TODO: Определить, где именно должен закрываться общий outputCh (скорее всего, в Fan-In)
	}()
}

// worker - это функция, выполняемая каждой отдельной рабочей горутиной.
func (wp *WorkerPool) worker(ctx context.Context, id int) {
	defer wp.wg.Done()
	slog.Debug("Worker started", "pool", wp.name, "worker_id", id)

	for {
		select {
		case <-ctx.Done():
			slog.Debug("Worker stopping", "pool", wp.name, "worker_id", id, "reason", ctx.Err())
			return
		case price, ok := <-wp.inputCh:
			if !ok {
				slog.Debug("Worker stopping, input channel closed", "pool", wp.name, "worker_id", id)
				return // Входной канал закрыт, воркер завершает работу
			}

			// Выполняем полезную работу
			processedPrice := wp.processFunc(price)

			// Отправляем обработанные данные в выходной канал
			select {
			case wp.outputCh <- processedPrice:
				// Успешно отправлено
			case <-ctx.Done(): // Проверяем контекст еще раз на случай, если outputCh был заблокирован
				slog.Debug("Worker stopping during output send", "pool", wp.name, "worker_id", id, "symbol", processedPrice.Symbol)
				return
			default:
				// Если выходной канал заблокирован, логируем и возможно, пропускаем.
				slog.Warn("Output channel full, dropping processed price in WorkerPool",
					"pool", wp.name,
					"worker_id", id,
					"symbol", processedPrice.Symbol,
				)
			}
		}
	}
}
