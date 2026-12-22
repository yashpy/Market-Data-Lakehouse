// Command ingest consumes ticks from Kafka into the landing zone and price cache.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/env"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/ingest"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/store"
)

func main() {
	idle := flag.Duration("idle-exit", 0, "stop after this long without messages (0 = run forever)")
	flag.Parse()

	opts, err := redis.ParseURL(env.Or("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		slog.Error("REDIS_URL", "err", err)
		os.Exit(1)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	st, err := ingest.Run(ctx, ingest.Config{
		Brokers:    strings.Split(env.Or("KAFKA_BROKERS", "localhost:9092"), ","),
		Topic:      env.Or("KAFKA_TOPIC", "ticks"),
		Group:      env.Or("KAFKA_GROUP", "lakehouse-ingest"),
		LandingDir: env.Or("LANDING_DIR", ".landing/ticks"),
		IdleExit:   *idle,
	}, store.New(rdb))
	busy := time.Since(start) - *idle
	fmt.Printf("landed=%d quarantined=%d elapsed=%.1fs\n", st.Landed, st.Quarantined, busy.Seconds())
	if err != nil {
		slog.Error("ingest stopped", "err", err)
		os.Exit(1)
	}
}
