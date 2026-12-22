package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	Port             string
	MainAPIKey       string
	APIToken         string
	DBHost           string
	DBPort           string
	DBUser           string
	DBPassword       string
	DBName           string
	DBSSLMode        string
	TicketTTL        time.Duration
	EventTTL         time.Duration
	FinishedTreeTTL  time.Duration
	StaleInProgress  time.Duration
	LogLevel         string
	CORSOrigin       string
	RabbitMQURL      string
	RabbitMQQueue    string
	RabbitMQPrefetch int
	KafkaBrokers     []string
	KafkaTopic       string
	KafkaGroupID     string
}

func Load() (Config, error) {
	_ = godotenv.Load()
	if env := os.Getenv("ENV_FILE"); env != "" {
		_ = godotenv.Overload(env)
	}

	cfg := Config{
		Port:          env("APP_PORT", "8080"),
		MainAPIKey:    os.Getenv("MAIN_API_KEY"),
		APIToken:      os.Getenv("API_TOKEN"),
		DBHost:        os.Getenv("DB_HOST"),
		DBPort:        env("DB_PORT", "5432"),
		DBUser:        os.Getenv("DB_USER"),
		DBPassword:    os.Getenv("DB_PASSWORD"),
		DBName:        os.Getenv("DB_NAME"),
		DBSSLMode:     env("DB_SSLMODE", "disable"),
		LogLevel:      env("LOG_LEVEL", "info"),
		CORSOrigin:    os.Getenv("CORS_ORIGIN"),
		RabbitMQURL:   os.Getenv("RABBITMQ_URL"),
		RabbitMQQueue: env("RABBITMQ_QUEUE", "progress_watcher"),
		KafkaTopic:    env("KAFKA_TOPIC", "progress_watcher"),
		KafkaGroupID:  env("KAFKA_GROUP_ID", "progress-watcher"),
	}
	if cfg.MainAPIKey == "" {
		return Config{}, fmt.Errorf("MAIN_API_KEY is required")
	}
	if cfg.APIToken == "" {
		return Config{}, fmt.Errorf("API_TOKEN is required")
	}
	ttl, err := durationSeconds("WS_TICKET_TTL", 60)
	if err != nil {
		return Config{}, err
	}
	cfg.TicketTTL = ttl
	cfg.EventTTL, err = optionalDuration("EVENT_TTL")
	if err != nil {
		return Config{}, err
	}
	cfg.FinishedTreeTTL, err = optionalDuration("FINISHED_TREE_TTL")
	if err != nil {
		return Config{}, err
	}
	cfg.StaleInProgress, err = optionalSeconds("STALE_IN_PROGRESS_TTL")
	if err != nil {
		return Config{}, err
	}
	cfg.RabbitMQPrefetch = 100
	if raw := os.Getenv("RABBITMQ_PREFETCH"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("RABBITMQ_PREFETCH must be a positive number")
		}
		cfg.RabbitMQPrefetch = n
	}
	for _, broker := range strings.Split(os.Getenv("KAFKA_BROKERS"), ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, broker)
		}
	}
	if cfg.DBHost == "" || cfg.DBUser == "" || cfg.DBName == "" {
		return Config{}, fmt.Errorf("DB_HOST, DB_USER and DB_NAME are required")
	}
	return cfg, nil
}

func (c Config) DSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		c.DBUser, c.DBPassword, c.DBHost, c.DBPort, c.DBName, c.DBSSLMode)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func durationSeconds(key string, fallback int) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return time.Duration(fallback) * time.Second, nil
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return 0, fmt.Errorf("%s must be a positive number of seconds", key)
	}
	return time.Duration(sec) * time.Second, nil
}

func optionalSeconds(key string) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, nil
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return 0, fmt.Errorf("%s must be a positive number of seconds", key)
	}
	return time.Duration(sec) * time.Second, nil
}

func optionalDuration(key string) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive Go duration", key)
	}
	return d, nil
}
