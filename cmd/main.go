package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/new-kafka/broker/internal/broker"
	"github.com/new-kafka/broker/internal/config"
	httpserver "github.com/new-kafka/broker/internal/http-server"
	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
	ginprometheus "github.com/zsais/go-gin-prometheus"
)

const configDir = "./config"

func main() {
	if err := run(); err != nil {
		log.WithError(err).Fatal("broker stopped with error")
	}
}

func run() error {
	cfg, err := config.Load(configDir)
	if err != nil {
		return err
	}
	level, err := log.ParseLevel(cfg.LogLevel)
	if err != nil {
		return fmt.Errorf("log_level: %w", err)
	}
	log.SetLevel(level)
	gin.SetMode(gin.ReleaseMode)

	if cfg.APIKey == "" {
		log.Warn("API_KEY is empty: authentication is DISABLED")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := broker.Open(ctx, cfg.Postgres.DSN(), cfg.Postgres.MaxOpenConns, cfg.Postgres.MaxIdleConns)
	if err != nil {
		return err
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.WithError(err).Error("closing database pool")
		}
	}()

	metrics, err := httpserver.NewMetrics(cfg.Name, prometheus.DefaultRegisterer)
	if err != nil {
		return fmt.Errorf("register metrics: %w", err)
	}
	prom := ginprometheus.NewPrometheus(cfg.Name)

	engine := httpserver.NewRouter(store, metrics, prom, httpserver.Options{
		HealthCheckPath: cfg.HealthCheckPath,
		APIKey:          cfg.APIKey,
		MaxBodyBytes:    cfg.MaxBodyBytes,
	})

	srv := &http.Server{
		Addr:              net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.Port)),
		Handler:           engine,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.ListenAndServe()
	}()
	log.WithFields(log.Fields{"addr": srv.Addr, "name": cfg.Name, "log_level": level.String()}).Info("broker listening")

	select {
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutdown signal received, draining requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	log.Info("broker stopped")
	return nil
}
