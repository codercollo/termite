package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/codercollo/termite/internal/config"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
)

func main() {
	envPath := os.Getenv("TERMITE_ENV_FILE")
	if envPath == "" {
		if _, err := os.Stat(".env"); err == nil {
			envPath = ".env"
		}
	}

	cfg, err := config.Load(envPath)
	logger := server.NewLogger(cfg.LogLevel, os.Stdout)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to load configuration")
	}

	eng, err := storage.OpenEngine(storage.EngineConfig{
		Dir:                cfg.DataDir,
		MemtableFlushBytes: cfg.MemtableFlushBytes,
		TombstoneTTL:       time.Duration(cfg.TombstoneTTLHours) * time.Hour,
	})
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to open storage engine")
	}
	defer func() {
		_ = eng.Close()
	}()

	backend := &server.LocalKVBackend{
		NodeID: cfg.NodeID,
		Engine: eng,
	}

	srv, err := server.New(cfg, backend, logger)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to initialize server")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := srv.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("server exited with error")
	}
}
