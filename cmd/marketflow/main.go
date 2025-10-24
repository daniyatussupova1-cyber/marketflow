package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"marketflow/internal/adapters/inbound/handler"
	"marketflow/internal/adapters/inbound/transport"
	"marketflow/internal/adapters/outbound/exchange"
	"marketflow/internal/adapters/outbound/postgres"
	"marketflow/internal/adapters/outbound/redis"
	"marketflow/internal/concurrency"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

func main() {
	helpFlag := flag.Bool("help", false, "Show usage information")
	portFlag := flag.Int("port", 0, "Port number")
	flag.Parse()

	if *helpFlag {
		printUsage()
		return
	}

	cfg := loadConfigFromEnv()
	if *portFlag > 0 {
		cfg.App.Port = *portFlag
	}

	initLogging(cfg.App.LogLevel)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		slog.Info("Received shutdown signal", "signal", sig)
		cancel()
	}()

	redisClient, err := redis.NewClient(cfg.Redis)
	if err != nil {
		log.Fatalf("Failed to initialize Redis: %v", err)
	}
	defer redisClient.Close()
	slog.Info("Redis connected successfully")

	postgresClient, err := postgres.NewPostgresRepository(cfg.Postgres)
	if err != nil {
		log.Fatalf("Failed to initialize PostgreSQL: %v", err)
	}
	defer postgresClient.Close()
	slog.Info("PostgreSQL connected successfully")

	app := NewApplication(cfg, redisClient, postgresClient)
	if err := app.Start(ctx); err != nil {
		log.Fatalf("Failed to start application: %v", err)
	}

	slog.Info("MarketFlow started successfully", "port", cfg.App.Port, "mode", cfg.App.Mode)

	<-ctx.Done()
	slog.Info("Shutting down gracefully...")
	app.Stop()

	// Wait for cleanup with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	done := make(chan struct{})
	go func() {
		app.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("Shutdown completed successfully")
	case <-shutdownCtx.Done():
		slog.Warn("Shutdown timeout exceeded, forcing exit")
	}
}

type Application struct {
	cfg            *config.Config
	cache          *redis.Client
	storage        *postgres.PostgresRepository
	server         *transport.Server
	currentMode    string
	cancelExchange context.CancelFunc
	modeHandler    *handler.ModeHandler
	mu             sync.RWMutex
	mainCtx        context.Context
	wg             sync.WaitGroup
}

func NewApplication(cfg *config.Config, cache *redis.Client, storage *postgres.PostgresRepository) *Application {
	return &Application{
		cfg:         cfg,
		cache:       cache,
		storage:     storage,
		currentMode: cfg.App.Mode,
	}
}

func (app *Application) Start(ctx context.Context) error {
	app.mainCtx = ctx

	h := handler.NewHandler(app.cache, app.storage)
	app.modeHandler = handler.NewModeHandler(app.cache, app.storage, app.cfg, app.RestartDataCollection)
	h.SetModeHandler(app.modeHandler)

	app.server = transport.NewServer(app.cfg.App.Port, h)

	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		if err := app.server.Start(); err != nil {
			slog.Error("HTTP server error", "error", err)
		}
	}()

	if err := app.startDataCollection(ctx); err != nil {
		return err
	}

	return nil
}

func (app *Application) RestartDataCollection(newMode string) error {
	app.mu.Lock()
	defer app.mu.Unlock()

	slog.Info("Restarting data collection", "old_mode", app.currentMode, "new_mode", newMode)

	// Cancel existing data collection
	if app.cancelExchange != nil {
		app.cancelExchange()

		// Wait for goroutines to finish with timeout
		done := make(chan struct{})
		go func() {
			app.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
			slog.Info("Previous data collection stopped successfully")
		case <-time.After(5 * time.Second):
			slog.Warn("Timeout waiting for previous data collection to stop")
		}
	}

	app.currentMode = newMode
	app.cfg.App.Mode = newMode

	return app.startDataCollection(app.mainCtx)
}

func (app *Application) startDataCollection(ctx context.Context) error {
	exchangeCtx, cancel := context.WithCancel(ctx)
	app.cancelExchange = cancel

	var sources []domain.ExchangeSource

	if app.currentMode == "live" {
		slog.Info("Starting LIVE mode with real exchanges")
		sources = []domain.ExchangeSource{
			exchange.NewLiveExchange("live-exchange1", "exchange1", 40101),
			exchange.NewLiveExchange("live-exchange2", "exchange2", 40102),
			exchange.NewLiveExchange("live-exchange3", "exchange3", 40103),
		}
	} else {
		slog.Info("Starting TEST mode with generators")
		testCfg := config.TestGeneratorConfig{
			GenerationInterval: 100 * time.Millisecond,
			Symbols:            []string{"BTCUSDT", "DOGEUSDT", "TONUSDT", "SOLUSDT", "ETHUSDT"},
		}
		sources = []domain.ExchangeSource{
			exchange.NewTestGenerator("test-exchange1", testCfg),
			exchange.NewTestGenerator("test-exchange2", testCfg),
			exchange.NewTestGenerator("test-exchange3", testCfg),
		}
	}

	var fanInInputs []<-chan domain.Price

	for _, source := range sources {
		sourceChan := make(chan domain.Price, 100)

		app.wg.Add(1)
		go func(src domain.ExchangeSource, ch chan domain.Price) {
			defer app.wg.Done()
			defer close(ch)

			if err := src.StartFetching(exchangeCtx, ch); err != nil {
				if exchangeCtx.Err() == nil {
					slog.Error("Exchange fetch error", "exchange", src.GetName(), "error", err)
				}
			}
		}(source, sourceChan)

		fanOut := concurrency.NewFanOutDistributor(
			source.GetName()+"-fanout",
			sourceChan,
			5,
			50,
		)
		fanOut.Start(exchangeCtx)

		outputChans := fanOut.GetOutputChannels()

		for i, ch := range outputChans {
			workerOutputChan := make(chan domain.Price, 500)

			workerPool := concurrency.NewWorkerPool(
				fmt.Sprintf("%s-worker-%d", source.GetName(), i),
				1,
				ch,
				workerOutputChan,
				app.processPrice,
			)
			workerPool.Start(exchangeCtx)

			fanInInputs = append(fanInInputs, workerOutputChan)
		}
	}

	fanIn := concurrency.NewFanInAggregator("global-fanin", fanInInputs, 1000)
	fanIn.Start(exchangeCtx)

	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		app.collectAndAggregate(exchangeCtx, fanIn.GetOutputChannel())
	}()

	return nil
}

func (app *Application) processPrice(price domain.Price) domain.Price {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	if err := app.cache.SetPrice(ctx, price); err != nil {
		slog.Debug("Failed to cache price", "symbol", price.Symbol, "exchange", price.Exchange, "error", err)
	}
	return price
}

func (app *Application) collectAndAggregate(ctx context.Context, priceChan <-chan domain.Price) {
	priceBuffer := make(map[string][]domain.Price)
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("Stopping price collection and aggregation")
			// Save remaining data before exit
			if len(priceBuffer) > 0 {
				app.aggregateAndSave(context.Background(), priceBuffer)
			}
			return
		case price, ok := <-priceChan:
			if !ok {
				slog.Info("Price channel closed, saving final data")
				if len(priceBuffer) > 0 {
					app.aggregateAndSave(context.Background(), priceBuffer)
				}
				return
			}
			key := fmt.Sprintf("%s:%s", price.Symbol, price.Exchange)
			priceBuffer[key] = append(priceBuffer[key], price)
		case <-ticker.C:
			if len(priceBuffer) > 0 {
				app.aggregateAndSave(ctx, priceBuffer)
				priceBuffer = make(map[string][]domain.Price)
			}
		}
	}
}

func (app *Application) aggregateAndSave(ctx context.Context, priceBuffer map[string][]domain.Price) {
	var aggregatedPrices []domain.AggregatedPrice

	for key, prices := range priceBuffer {
		if len(prices) == 0 {
			continue
		}

		var sum, min, max float64
		min = prices[0].Value
		max = prices[0].Value

		for _, p := range prices {
			sum += p.Value
			if p.Value < min {
				min = p.Value
			}
			if p.Value > max {
				max = p.Value
			}
		}

		avg := sum / float64(len(prices))

		aggregatedPrices = append(aggregatedPrices, domain.AggregatedPrice{
			Symbol:       prices[0].Symbol,
			Exchange:     prices[0].Exchange,
			Timestamp:    time.Now(),
			AveragePrice: avg,
			MinPrice:     min,
			MaxPrice:     max,
		})

		slog.Debug("Aggregated prices",
			"key", key,
			"count", len(prices),
			"avg", avg,
			"min", min,
			"max", max)
	}

	if len(aggregatedPrices) > 0 {
		saveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		if err := app.storage.SaveAggregatedPrices(saveCtx, aggregatedPrices); err != nil {
			slog.Error("Failed to save aggregated prices", "error", err)
		} else {
			slog.Info("Saved aggregated prices to PostgreSQL", "count", len(aggregatedPrices))
		}
	}
}

func (app *Application) Stop() {
	if app.cancelExchange != nil {
		app.cancelExchange()
	}
	if app.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		app.server.Stop(ctx)
	}
}

func loadConfigFromEnv() *config.Config {
	return &config.Config{
		App: config.AppConfig{
			Port:      getEnvAsInt("APP_PORT", 8080),
			Mode:      getEnv("APP_MODE", "test"),
			LogLevel:  getEnv("LOG_LEVEL", "info"),
			LogFormat: getEnv("LOG_FORMAT", "text"),
		},
		Redis: config.RedisConfig{
			Host:         getEnv("REDIS_HOST", "localhost"),
			Port:         getEnvAsInt("REDIS_PORT", 6379),
			Password:     getEnv("REDIS_PASSWORD", ""),
			DB:           getEnvAsInt("REDIS_DB", 0),
			PoolSize:     getEnvAsInt("REDIS_POOL_SIZE", 10),
			MinIdleConns: getEnvAsInt("REDIS_MIN_IDLE_CONNS", 5),
		},
		Postgres: config.PostgresConfig{
			Host:              getEnv("DB_HOST", "localhost"),
			Port:              getEnvAsInt("DB_PORT", 5432),
			User:              getEnv("DB_USER", "postgres"),
			Password:          getEnv("DB_PASSWORD", "postgres"),
			DBName:            getEnv("DB_NAME", "marketflow"),
			SSLMode:           getEnv("DB_SSLMODE", "disable"),
			MaxConnections:    getEnvAsInt("DB_MAX_CONNECTIONS", 25),
			MinConnections:    getEnvAsInt("DB_MIN_CONNECTIONS", 5),
			ConnectionTimeout: time.Duration(getEnvAsInt("DB_CONNECTION_TIMEOUT", 10)) * time.Second,
		},
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	valueStr := os.Getenv(key)
	if valueStr == "" {
		return defaultValue
	}
	var value int
	if _, err := fmt.Sscanf(valueStr, "%d", &value); err != nil {
		return defaultValue
	}
	return value
}

func initLogging(level string) {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: logLevel,
	}))
	slog.SetDefault(logger)
}

func printUsage() {
	fmt.Println(`Usage:
  marketflow [--port <N>]
  marketflow --help

Options:
  --port N     Port number (default: 8080)
  --help       Show this help message

Environment Variables:
  APP_PORT                 Application port (default: 8080)
  APP_MODE                 Mode: test or live (default: test)
  LOG_LEVEL                Logging level: Info, info, warn, error (default: info)
  REDIS_HOST               Redis host (default: localhost)
  REDIS_PORT               Redis port (default: 6379)
  DB_HOST                  PostgreSQL host (default: localhost)
  DB_PORT                  PostgreSQL port (default: 5432)
  DB_USER                  PostgreSQL user (default: postgres)
  DB_PASSWORD              PostgreSQL password (default: postgres)
  DB_NAME                  PostgreSQL database name (default: marketflow)`)
}
