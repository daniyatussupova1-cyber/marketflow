package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

type Config struct {
	App           AppConfig           `json:"app"`
	Redis         RedisConfig         `json:"redis"`
	Postgres      PostgresConfig      `json:"postgres"`
	Exchanges     []ExchangeConfig    `json:"exchanges"`
	TestGenerator TestGeneratorConfig `json:"test_generator"`
}

type AppConfig struct {
	Port      int    `json:"port"`
	Mode      string `json:"mode"`
	LogLevel  string `json:"log_level"`
	LogFormat string `json:"log_format"`
}

type RedisConfig struct {
	Host         string `json:"host"`
	Port         int    `json:"port"`
	Password     string `json:"password"`
	DB           int    `json:"db"`
	PoolSize     int    `json:"pool_size"`
	MinIdleConns int    `json:"min_idle_conns"`
}

type PostgresConfig struct {
	Host              string        `json:"host"`
	Port              int           `json:"port"`
	User              string        `json:"user"`
	Password          string        `json:"password"`
	DBName            string        `json:"dbname"`
	SSLMode           string        `json:"sslmode"`
	MaxConnections    int           `json:"max_connections"`
	MinConnections    int           `json:"min_connections"`
	ConnectionTimeout time.Duration `json:"connection_timeout"`
}

type ExchangeConfig struct {
	Name string `json:"name"`
	Host string `json:"host"`
	Port int    `json:"port"`
}

type TestGeneratorConfig struct {
	GenerationInterval time.Duration `json:"generation_interval"`
	Symbols            []string      `json:"symbols"`
}

func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("ошибка чтения файла конфигурации: %w", err)
	}
	defer file.Close()

	var cfg Config
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("ошибка разбора файла конфигурации: %w", err)
	}

	if err := validateConfig(&cfg); err != nil {
		return nil, fmt.Errorf("ошибка валидации конфигурации: %w", err)
	}

	return &cfg, nil
}

func validateConfig(cfg *Config) error {
	if cfg.App.Port <= 0 {
		return fmt.Errorf("некорректный порт приложения")
	}

	if cfg.App.Mode != "test" && cfg.App.Mode != "live" {
		return fmt.Errorf("некорректный режим работы: %s", cfg.App.Mode)
	}

	if len(cfg.TestGenerator.Symbols) == 0 {
		return fmt.Errorf("не указаны символы для тестового генератора")
	}

	return nil
}
