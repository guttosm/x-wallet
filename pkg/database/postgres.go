// Package database provides the PostgreSQL connection shared by every service.
package database

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// connectTimeout is how long the first connection to the database may take.
	connectTimeout = 10 * time.Second

	// defaultMaxConns is the size of the pool of a service. The default of pgx is the number of
	// CPUs, and no less than 4, which the consumers, the relay and the requests of a service would
	// fight over. The sum over every replica must stay below max_connections of the server.
	defaultMaxConns = 16

	// maxConnsParameter is the setting of the connection URL that overrides it.
	maxConnsParameter = "pool_max_conns"
)

// ConnectPostgresContext establishes a connection pool to a PostgreSQL database.
//
//   - Gives up after 10 seconds, or as soon as ctx is cancelled.
//   - The pool has at most 16 connections, unless the URL says otherwise with pool_max_conns.
//   - Only the connection attempt follows ctx: the pool it returns lives until it is closed.
//
// It returns the connection pool. The caller is responsible for closing it.
func ConnectPostgresContext(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	config, err := poolConfig(databaseURL)
	if err != nil {
		return nil, err
	}

	config.ConnConfig.Tracer = &queryTracer{database: config.ConnConfig.Database}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	slog.InfoContext(ctx, "Connected to PostgreSQL", "database", pool.Config().ConnConfig.Database)

	return pool, nil
}

// poolConfig reads the settings of the pool from the URL, with the size a service needs.
func poolConfig(databaseURL string) (*pgxpool.Config, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}

	if !strings.Contains(databaseURL, maxConnsParameter) {
		config.MaxConns = defaultMaxConns
	}

	return config, nil
}
