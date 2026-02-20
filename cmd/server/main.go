package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/doniblaze/realtime-event-system/pkg/api"
	"github.com/doniblaze/realtime-event-system/pkg/broker/memory"
	"github.com/doniblaze/realtime-event-system/pkg/hub"
)

func main() {
	httpAddr := flag.String("addr", ":8080", "HTTP/WebSocket listen address")
	rateLimit := flag.Float64("rate-limit", 50, "Max events per second per client")
	rateBurst := flag.Int("rate-burst", 100, "Rate limiter burst size")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	brk := memory.New(logger)
	defer brk.Close()

	// Pre-create some default topics
	brk.CreateTopic("notifications", 4)
	brk.CreateTopic("events", 8)
	brk.CreateTopic("chat", 4)

	hubConfig := hub.DefaultHubConfig()
	hubConfig.RateLimit = *rateLimit
	hubConfig.RateBurst = *rateBurst
	hubConfig.Logger = logger

	h := hub.NewHub(brk, hubConfig)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		h.Run(ctx)
	}()

	apiServer := api.NewServer(h, brk, logger)
	httpServer := &http.Server{
		Addr:         *httpAddr,
		Handler:      apiServer,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("server starting", slog.String("addr", *httpAddr))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", slog.String("error", err.Error()))
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	httpServer.Shutdown(shutdownCtx)

	wg.Wait()
	logger.Info("server stopped")
}
