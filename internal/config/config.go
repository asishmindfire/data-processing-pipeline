package config

import (
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	Port              string
	DBPath            string
	ValidationWorkers int
	TransformWorkers  int
}

func LoadConfig() *Config {
	_ = godotenv.Load()
	
	return &Config{
		Port:              getEnv("PORT", "8080"),
		DBPath:            getEnv("DB_PATH", "./pipeline.db"),
		ValidationWorkers: getEnvAsInt("VALIDATION_WORKERS", 5),
		TransformWorkers:  getEnvAsInt("TRANSFORM_WORKERS", 5),
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvAsInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}
