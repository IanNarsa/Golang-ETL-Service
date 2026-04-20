package config

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
)

// InitDB initializes a connection pool to the PostgreSQL database.
func InitDB(dsn string) (*pgxpool.Pool, error) {
	// Parse the config from the DSN
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("error parsing database DSN: %w", err)
	}

	// Create a new connection pool
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("error creating database connection pool: %w", err)
	}

	// Ping the DB to ensure connectivity
	if err := pool.Ping(context.Background()); err != nil {
		return nil, fmt.Errorf("error pinging database: %w", err)
	}

	log.Println("Database connection pool established successfully.")
	return pool, nil
}
