package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"marketflow/internal/adapters/exchange"
	"marketflow/internal/adapters/redis" // <--- Добавлен импорт Redis адаптера
	"marketflow/internal/concurrency"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to the configuration file")
	port := flag.Int("port", 0, "Port number for the HTTP server (overrides config)")
	help := flag.Bool("help", false, "Display usage information")
	flag.Parse()

	if *help {
		printUsage()
		os.Exit(0)
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		os.Exit(1)
	}

	if *port != 0 {
		cfg.App.Port = *port
	} else if cfg.App.Port == 0 {
		cfg.App.Port = 8080
	}

	setupLogger(cfg.Log)
	slog.Info("Application starting up...", "config_path", *configPath, "app_mode", cfg.App.Mode)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// --- Инициализация Redis Cache ---
	redisCache, err := redis.NewRedisCache(cfg.Redis, cfg.App)
	if err != nil {
		slog.Error("Failed to initialize Redis cache", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := redisCache.Close(); err != nil {
			slog.Error("Failed to close Redis client", "error", err)
		}
	}()

	// --- 1. Источники данных (пока только TestGenerator) ---
	generatorOutputChan := make(chan domain.Price, 100) // Увеличил буфер для генератора
	testGen := exchange.NewTestGenerator("TestExchange", cfg.TestGenerator)

	wg.Add(1)
	go func() {
		defer wg.Done()
		err := testGen.StartFetching(ctx, generatorOutputChan)
		if err != nil && err != context.Canceled {
			slog.Error("Test generator stopped with error", "generator", testGen.GetName(), "error", err)
		}
		close(generatorOutputChan) // Важно: закрыть канал после завершения генератора
	}()

	// --- 2. Fan-Out Distributor ---
	numWorkersPerExchange := cfg.App.WorkerPoolSizePerExchange
	distributor := concurrency.NewFanOutDistributor("TestExchange-Distributor", generatorOutputChan, numWorkersPerExchange, 5)
	distributor.Start(ctx)

	// --- 3. Worker Pool ---
	processedPricesFromTestExchangeWorkersChan := make(chan domain.Price, 100)

	workerInputChans := distributor.GetOutputChannels()
	workerProcessFunc := func(price domain.Price) domain.Price {
		slog.Debug("Worker processing price",
			"exchange", price.Exchange,
			"symbol", price.Symbol,
			"value", price.Value,
		)
		return price
	}

	for i, inputCh := range workerInputChans {
		workerPoolName := fmt.Sprintf("TestExchange-WorkerPool-%d", i+1)
		workerPool := concurrency.NewWorkerPool(
			workerPoolName,
			1,
			inputCh,
			processedPricesFromTestExchangeWorkersChan,
			workerProcessFunc,
		)
		workerPool.Start(ctx)
	}

	// --- 4. Fan-In Aggregator ---
	fanInInputChans := []<-chan domain.Price{
		processedPricesFromTestExchangeWorkersChan,
	}

	fanInAggregator := concurrency.NewFanInAggregator("GlobalFanInAggregator", fanInInputChans, 200)
	fanInAggregator.Start(ctx)

	// --- 5. Конечный потребитель агрегированных цен (теперь с Redis) ---
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				slog.Info("Final consumer stopped.", "reason", ctx.Err())
				return
			case price, ok := <-fanInAggregator.GetOutputChannel():
				if !ok {
					slog.Info("FanIn aggregator output channel closed, final consumer stopping.")
					return
				}
				slog.Info("Aggregated price received for further processing (Redis/PostgreSQL)",
					"exchange", price.Exchange,
					"symbol", price.Symbol,
					"value", price.Value,
					"timestamp", price.Timestamp.Format(time.RFC3339),
				)

				// --- Логика сохранения в Redis ---
				// 1. Сохраняем последнюю цену
				if err := redisCache.SaveLatestPrice(ctx, price); err != nil {
					slog.Error("Failed to save latest price to Redis", "error", err, "price", price)
				}

				// 2. Добавляем "сырую" цену для агрегации
				if err := redisCache.AddRawPrice(ctx, price); err != nil {
					slog.Error("Failed to add raw price to Redis", "error", err, "price", price)
				}
			}
		}
	}()

	slog.Info("Application initialized successfully.", "http_port", cfg.App.Port)
	slog.Debug("Configuration loaded",
		"postgres_host", cfg.Postgres.Host,
		"redis_port", cfg.Redis.Port,
		"exchange1_port", cfg.Exchanges.Exchange1.Port,
	)

	// Механизм graceful shutdown: ожидаем сигналы ОС
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	slog.Info("Received shutdown signal. Initiating graceful shutdown...")
	cancel()

	wg.Wait()
	slog.Info("All background goroutines finished.")
	slog.Info("Application shut down gracefully.")
	os.Exit(0)
}

// printUsage и setupLogger остаются без изменений
func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  marketflow [--config <path>] [--port <N>]")
	fmt.Println("  marketflow --help")
	fmt.Println("\nOptions:")
	fmt.Println("  --config <path> Path to the configuration file (default: config.yaml)")
	fmt.Println("  --port N        Port number for the HTTP server (overrides config.yaml value)")
	fmt.Println("  --help          Display usage information")
}

func setupLogger(logCfg config.LogConfig) {
	var level slog.Level
	switch strings.ToLower(logCfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	var handler slog.Handler
	if strings.ToLower(logCfg.Format) == "json" {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     level,
		})
	} else {
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     level,
		})
	}

	slog.SetDefault(slog.New(handler))
}
