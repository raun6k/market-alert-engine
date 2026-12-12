package cmd

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
)

const defaultDatabase = "data/alertengine.db"

type config struct {
	apiKey    string
	addr      string
	database  string
	restURL   string
	streamURL string
	stream    bool
	credits   int
	pprofAddr string
	logLevel  slog.Level
}

// loadConfig reads the environment. The stream is off unless asked for: the
// provider closes older connections when a key opens too many, so a local run
// could disconnect production.
func loadConfig() (config, error) {
	c := config{
		apiKey:    os.Getenv("API_KEY"),
		addr:      env("ADDR", ":8080"),
		database:  env("DATABASE_PATH", defaultDatabase),
		restURL:   env("TWELVE_DATA_URL", "https://api.twelvedata.com"),
		streamURL: env("TWELVE_DATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"),
		pprofAddr: os.Getenv("PPROF_ADDR"),
	}
	if c.apiKey == "" {
		return c, errors.New("API_KEY is not set; put your Twelve Data key in the environment")
	}
	var err error
	if c.stream, err = strconv.ParseBool(env("STREAM_ENABLED", "false")); err != nil {
		return c, fmt.Errorf("STREAM_ENABLED must be true or false: %w", err)
	}
	if c.credits, err = strconv.Atoi(env("CREDITS_PER_MINUTE", "610")); err != nil || c.credits < 200 {
		return c, errors.New("CREDITS_PER_MINUTE must be a whole number of at least 200")
	}
	if err = c.logLevel.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		return c, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	return c, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
