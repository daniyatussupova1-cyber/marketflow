package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"marketflow/internal/adapters/exchange"
	"marketflow/internal/adapters/postgres"
	"marketflow/internal/adapters/redis"
	"marketflow/internal/concurrency"
	"marketflow/internal/config"
	"marketflow/internal/domain"
	"marketflow/internal/transport"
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
	}

	initLogging(cfg.Log.Level, cfg.Log.Format)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Signal handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		slog.Info("Received shutdown signal")
		cancel()
	}()

	// Initialize databases
	redisClient, err := redis.NewClient(cfg.Redis)
	if err != nil {
		slog.Error("Failed to initialize Redis", "error", err)
		os.Exit(1)
	}
	defer redisClient.Close()

	postgresClient, err := postgres.NewClient(cfg.Postgres)
	if err != nil {
		slog.Error("Failed to initialize PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer postgresClient.Close()

	// Create market data pipeline
	priceChan := make(chan domain.Price, 100)
	wg := &sync.WaitGroup{}

	// Initialize market data source (exchange or test generator)
	var marketDataSource exchange.DataSource
	if cfg.App.Mode == "test" {
		marketDataSource = exchange.NewTestGenerator(cfg.TestGenerator)
	} else {
		marketDataSource = exchange.NewLiveExchange(cfg.Exchanges)
	}

	// Start market data fetching
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := marketDataSource.StartFetching(ctx, priceChan); err != nil {
			slog.Error("Market data fetching failed", "error", err)
			cancel()
		}
	}()

	// Initialize HTTP server
	server := transport.NewHTTPServer(cfg.App.Port, redisClient, postgresClient)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := server.Start(); err != nil {
			slog.Error("HTTP server failed", "error", err)
			cancel()
		}
	}()

	// Wait for shutdown
	<-ctx.Done()
	slog.Info("Shutting down application...")

	// Wait for all goroutines to finish
	wg.Wait()
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  marketflow [--config <path>] [--port <N>]")
	fmt.Println("  marketflow --help")
	fmt.Println()
	fmt.Println("Options:")
	fmt.Println("  --config <path>  Path to the configuration file (default: config.yaml)")
	fmt.Println("  --port <N>       Port number for the HTTP server (overrides config)")
	fmt.Println("  --help           Display this help message")
}

func initLogging(level, format string) {
	var logLevel slog.Level
	switch strings.ToLower(level) {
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

	var handler slog.Handler
	if format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     logLevel,
		})
	} else {
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     logLevel,
		})
	}

	slog.SetDefault(slog.New(handler))
}
