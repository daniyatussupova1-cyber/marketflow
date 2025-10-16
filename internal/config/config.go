package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	App           AppConfig           `yaml:"app"`
	Redis         RedisConfig         `yaml:"redis"`
	Postgres      PostgresConfig      `yaml:"postgres"`
	Exchanges     []ExchangeConfig    `yaml:"exchanges"`
	TestGenerator TestGeneratorConfig `yaml:"test_generator"`
}

type AppConfig struct {
	Port      int    `yaml:"port"`
	Mode      string `yaml:"mode"`
	LogLevel  string `yaml:"log_level"`
	LogFormat string `yaml:"log_format"`
}

type RedisConfig struct {
	Host         string `yaml:"host"`
	Port         int    `yaml:"port"`
	Password     string `yaml:"password"`
	DB           int    `yaml:"db"`
	PoolSize     int    `yaml:"pool_size"`
	MinIdleConns int    `yaml:"min_idle_conns"`
}

type PostgresConfig struct {
	Host              string        `yaml:"host"`
	Port              int           `yaml:"port"`
	User              string        `yaml:"user"`
	Password          string        `yaml:"password"`
	DBName            string        `yaml:"dbname"`
	SSLMode           string        `yaml:"sslmode"`
	MaxConnections    int           `yaml:"max_connections"`
	MinConnections    int           `yaml:"min_connections"`
	ConnectionTimeout time.Duration `yaml:"connection_timeout"`
}

type ExchangeConfig struct {
	Name string `yaml:"name"`
	Host string `yaml:"host"`
	Port int    `yaml:"port"`
}

type TestGeneratorConfig struct {
	GenerationInterval time.Duration `yaml:"generation_interval"`
	Symbols            []string      `yaml:"symbols"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ошибка чтения файла конфигурации: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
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
