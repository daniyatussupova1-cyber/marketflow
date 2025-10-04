package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"marketflow/internal/config" // Import вашего пакета config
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

	// 1. Загрузка конфигурации
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		os.Exit(1)
	}

	// Если порт указан через флаг, он имеет приоритет
	if *port != 0 {
		cfg.App.Port = *port
	} else if cfg.App.Port == 0 {
		// Установить порт по умолчанию, если не указан нигде
		cfg.App.Port = 8080
	}

	// 2. Настройка логирования
	setupLogger(cfg.Log)
	slog.Info("Application starting up...", "config_path", *configPath, "app_mode", cfg.App.Mode)

	// --- Здесь будет остальная логика инициализации приложения (PostgreSQL, Redis, HTTP-сервер, горутины) ---

	slog.Info("Application initialized successfully.", "http_port", cfg.App.Port)

	// Пример: Проверка, что конфигурация загружена и доступны ее поля
	slog.Debug("Configuration loaded",
		"postgres_host", cfg.Postgres.Host,
		"redis_port", cfg.Redis.Port,
		"exchange1_port", cfg.Exchanges.Exchange1.Port,
	)

	// В реальном приложении здесь будет запуск сервера и ожидание сигналов
	// Для демонстрации пока просто ждем, чтобы main горутина не завершилась
	select {}
}

// printUsage выводит информацию об использовании
func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  marketflow [--config <path>] [--port <N>]")
	fmt.Println("  marketflow --help")
	fmt.Println("\nOptions:")
	fmt.Println("  --config <path> Path to the configuration file (default: config.yaml)")
	fmt.Println("  --port N        Port number for the HTTP server (overrides config.yaml value)")
	fmt.Println("  --help          Display usage information")
}

// setupLogger инициализирует глобальный логгер slog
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
		level = slog.LevelInfo // По умолчанию INFO
	}

	var handler slog.Handler
	if strings.ToLower(logCfg.Format) == "json" {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true, // Добавляет имя файла и номер строки
			Level:     level,
		})
	} else {
		// Default to Text handler
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     level,
		})
	}

	slog.SetDefault(slog.New(handler))
}
