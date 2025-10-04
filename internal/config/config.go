package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config - корневая структура для всей конфигурации приложения
type Config struct {
	App           AppConfig           `yaml:"app"`
	Postgres      PostgresConfig      `yaml:"postgres"`
	Redis         RedisConfig         `yaml:"redis"`
	Exchanges     ExchangesConfig     `yaml:"exchanges"`
	TestGenerator TestGeneratorConfig `yaml:"testGenerator"`
	Log           LogConfig           `yaml:"log"`
}

// AppConfig - конфигурация основных параметров приложения
type AppConfig struct {
	Port                      int           `yaml:"port"`
	Mode                      string        `yaml:"mode"` // "live" or "test"
	WorkerPoolSizePerExchange int           `yaml:"workerPoolSizePerExchange"`
	AggregationInterval       time.Duration `yaml:"aggregationInterval"`
	RedisRetentionDuration    time.Duration `yaml:"redisRetentionDuration"`
}

// PostgresConfig - конфигурация подключения к PostgreSQL
type PostgresConfig struct {
	Host              string        `yaml:"host"`
	Port              int           `yaml:"port"`
	User              string        `yaml:"user"`
	Password          string        `yaml:"password"`
	DBName            string        `yaml:"dbname"`
	SSLMode           string        `yaml:"sslmode"`
	MaxConnections    int           `yaml:"maxConnections"`
	MinConnections    int           `yaml:"minConnections"`
	ConnectionTimeout time.Duration `yaml:"connectionTimeout"`
}

// RedisConfig - конфигурация подключения к Redis
type RedisConfig struct {
	Host        string        `yaml:"host"`
	Port        int           `yaml:"port"`
	Password    string        `yaml:"password"`
	DB          int           `yaml:"db"`
	PoolSize    int           `yaml:"poolSize"`
	DialTimeout time.Duration `yaml:"dialTimeout"`
}

// ExchangesConfig - конфигурация для внешних бирж
type ExchangesConfig struct {
	Exchange1 ExchangeDetails `yaml:"exchange1"`
	Exchange2 ExchangeDetails `yaml:"exchange2"`
	Exchange3 ExchangeDetails `yaml:"exchange3"`
}

// ExchangeDetails - детали подключения к конкретной бирже
type ExchangeDetails struct {
	Host string `yaml:"host"`
	Port int    `yaml:"port"`
}

// TestGeneratorConfig - конфигурация для генератора тестовых данных
type TestGeneratorConfig struct {
	Host               string        `yaml:"host"`
	Port               int           `yaml:"port"`
	GenerationInterval time.Duration `yaml:"generationInterval"`
}

// LogConfig - конфигурация логирования
type LogConfig struct {
	Level  string `yaml:"level"`  // debug, info, warn, error
	Format string `yaml:"format"` // text, json
}

// LoadConfig загружает конфигурацию из указанного файла
func LoadConfig(path string) (*Config, error) {
	configData, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	err = yaml.Unmarshal(configData, &cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	return &cfg, nil
}
