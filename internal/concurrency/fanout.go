package concurrency

import (
	"context"
	"log/slog"
	"marketflow/internal/domain"
)

// FanOutDistributor принимает данные из входного канала и распределяет их по N выходным каналам.
type FanOutDistributor struct {
	name        string // Имя дистрибьютора, например, "Exchange1-FanOut"
	inputCh     <-chan domain.Price
	outputChans []chan domain.Price // ИЗМЕНЕНО: теперь это двунаправленные каналы
}

// NewFanOutDistributor создает новый экземпляр FanOutDistributor.
func NewFanOutDistributor(name string, inputCh <-chan domain.Price, numWorkers int, bufferSize int) *FanOutDistributor {
	outputChans := make([]chan domain.Price, numWorkers) // ИЗМЕНЕНО: создание двунаправленных каналов
	for i := 0; i < numWorkers; i++ {
		outputChans[i] = make(chan domain.Price, bufferSize)
	}
	return &FanOutDistributor{
		name:        name,
		inputCh:     inputCh,
		outputChans: outputChans,
	}
}

// Start запускает дистрибьютор в отдельной горутине.
// Распределение данных происходит по раунд-робин алгоритму.
// Контекст используется для graceful shutdown.
func (f *FanOutDistributor) Start(ctx context.Context) {
	slog.Info("FanOut distributor started", "distributor", f.name, "output_channels", len(f.outputChans))

	go func() {
		defer slog.Info("FanOut distributor stopped", "distributor", f.name)

		workerIdx := 0
		for {
			select {
			case <-ctx.Done():
				// При получении сигнала отмены контекста, закрываем все выходные каналы
				for _, ch := range f.outputChans {
					close(ch)
				}
				return
			case price, ok := <-f.inputCh:
				if !ok {
					// Входной канал закрыт, закрываем выходные каналы и завершаем работу
					slog.Info("Input channel closed, stopping FanOut distributor", "distributor", f.name)
					for _, ch := range f.outputChans {
						close(ch)
					}
					return
				}

				// Отправляем цену в следующий по очереди канал рабочего
				// Используем select с default, чтобы не блокироваться, если все каналы рабочих забиты
				// (или просто ждать, если буфер полный). Выбор стратегии зависит от требований.
				// Сейчас мы логируем и пропускаем, если канал забит и нет других кейсов.
				// Более надежный вариант - это просто `f.outputChans[workerIdx] <- price`
				// и позволить ему блокироваться, пока рабочий не заберет.
				// Но с `default` мы избегаем потенциальной блокировки дистрибьютора.
				select {
				case f.outputChans[workerIdx] <- price:
					// Успешно отправлено
				case <-ctx.Done(): // Проверяем контекст еще раз на случай, если канал был заблокирован
					for _, ch := range f.outputChans {
						close(ch)
					}
					return
				default:
					// Если канал рабочего заблокирован, логируем и возможно, пропускаем.
					slog.Warn("Worker channel full, dropping price in FanOut",
						"distributor", f.name,
						"worker_idx", workerIdx,
						"symbol", price.Symbol,
					)
				}

				workerIdx = (workerIdx + 1) % len(f.outputChans) // Переходим к следующему рабочему
			}
		}
	}()
}

// GetOutputChannels возвращает список выходных каналов, к которым могут подключиться рабочие.
func (f *FanOutDistributor) GetOutputChannels() []<-chan domain.Price {
	// Преобразуем []chan в []<-chan для безопасности (только чтение)
	readOnlyChans := make([]<-chan domain.Price, len(f.outputChans))
	for i, ch := range f.outputChans {
		readOnlyChans[i] = ch // Теперь это присвоение работает, так как ch - двунаправленный
	}
	return readOnlyChans
}
