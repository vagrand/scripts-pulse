// @title Progress Watcher API
// @version 1.0
// @description Accepts process progress over HTTP and pushes it to authorized websocket clients.
// @BasePath /

// @securityDefinitions.apikey BearerAuth
// @in header
// @name Authorization
// @description Type "Bearer {token}" to authenticate. Read requests also accept a read token stored in the database.

package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "progress_watcher/docs"
	"progress_watcher/infra"
	"progress_watcher/internal/api"
	"progress_watcher/internal/config"
	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
	"progress_watcher/internal/ingest"
	"progress_watcher/internal/transport/kafka"
	"progress_watcher/internal/transport/rabbitmq"

	"github.com/labstack/echo/v4"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration", "err", err)
		os.Exit(1)
	}
	level := slog.LevelInfo
	if cfg.LogLevel == "debug" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})))

	db, err := infra.Open(cfg)
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}
	eng := &engine.Engine{DB: db, Now: time.Now}
	sockets := hub.New()
	queue := ingest.New(eng, sockets)
	e := echo.New()
	api.Register(e, api.Deps{
		Engine: eng, Hub: sockets, Queue: queue, MainKey: cfg.MainAPIKey, MasterToken: cfg.APIToken, TicketTTL: cfg.TicketTTL,
		CORSOrigin: cfg.CORSOrigin,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go cleanupLoop(ctx, eng, cfg.EventTTL, cfg.FinishedTreeTTL)
	if cfg.RabbitMQURL != "" {
		go rabbitmq.Run(ctx, rabbitmq.Config{URL: cfg.RabbitMQURL, Queue: cfg.RabbitMQQueue, Prefetch: cfg.RabbitMQPrefetch}, queue)
	}
	if len(cfg.KafkaBrokers) > 0 {
		go kafka.Run(ctx, kafka.Config{Brokers: cfg.KafkaBrokers, Topic: cfg.KafkaTopic, GroupID: cfg.KafkaGroupID}, queue)
	}
	go staleLoop(ctx, eng, sockets, cfg.StaleInProgress)

	go func() {
		slog.Info("http listening", "port", cfg.Port)
		if err := e.Start(":" + cfg.Port); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = e.Shutdown(shutdownCtx)
}

func staleLoop(ctx context.Context, eng *engine.Engine, sockets *hub.Hub, ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	every := 5 * time.Second
	if ttl < every {
		every = ttl
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			closed, err := eng.CloseStale(ctx, ttl)
			if err != nil {
				slog.Error("stale processes", "err", err)
				continue
			}
			for _, item := range closed {
				if len(item.Roots) == 0 {
					continue
				}
				tree, err := eng.Get(ctx, item.Roots[0], true)
				if err != nil {
					slog.Error("stale tree", "processId", item.Roots[0], "err", err)
					continue
				}
				sockets.PublishTree(tree, item.Updated, eng.NowUnix())
			}
		}
	}
}

func cleanupLoop(ctx context.Context, eng *engine.Engine, eventTTL, treeTTL time.Duration) {
	if eventTTL == 0 && treeTTL == 0 {
		return
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := eng.Cleanup(ctx, eventTTL, treeTTL); err != nil {
				slog.Error("history cleanup", "err", err)
			}
		}
	}
}
