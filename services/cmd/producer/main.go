// Command producer publishes synthetic ticks with injected duplicates, late events and
// poison messages, and prints exactly what the lakehouse should end up with.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/env"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/tick"
)

func main() {
	n := flag.Int("ticks", 100_000, "distinct ticks to generate, before duplicates")
	dup := flag.Float64("dup-rate", 0.05, "share of ticks sent twice")
	late := flag.Float64("late-rate", 0.03, "share of ticks with an older event time")
	bad := flag.Int("bad", 10, "poison messages to inject")
	seed := flag.Int64("seed", 7, "random seed")
	flag.Parse()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(env.Or("KAFKA_BROKERS", "localhost:9092"), ",")...),
		kgo.DefaultProduceTopic(env.Or("KAFKA_TOPIC", "ticks")),
		kgo.AllowAutoTopicCreation(),
		kgo.ProducerLinger(10*time.Millisecond),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer cl.Close()

	ctx := context.Background()
	var failed atomic.Int64
	sent := 0
	send := func(key string, value []byte) {
		sent++
		// Keyed by symbol: every version of a tick stays ordered in one partition.
		cl.Produce(ctx, &kgo.Record{Key: []byte(key), Value: value}, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
			}
		})
	}

	type key struct {
		sym string
		us  int64
	}
	rng := rand.New(rand.NewSource(*seed))
	prices := map[string]float64{}
	for _, s := range tick.Symbols {
		prices[s] = 50 + rng.Float64()*450
	}
	unique := make(map[key]struct{}, *n)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	start := time.Now()
	for i := 0; i < *n; i++ {
		sym := tick.Symbols[rng.Intn(len(tick.Symbols))]
		prices[sym] *= 1 + (rng.Float64()-0.5)*0.004
		at := base.Add(time.Duration(i) * time.Millisecond)
		if rng.Float64() < *late {
			at = at.Add(-time.Duration(5+rng.Intn(55)) * time.Second)
		}
		unique[key{sym, at.UnixMicro()}] = struct{}{}
		v, err := json.Marshal(tick.Tick{Symbol: sym, EventTime: at, Price: float64(int(prices[sym]*1e4)) / 1e4})
		if err != nil {
			panic(err)
		}
		send(sym, v)
		if rng.Float64() < *dup {
			send(sym, v)
		}
	}
	for i := 0; i < *bad; i++ {
		send("poison", []byte(`{"symbol":"","price":-1}`))
	}
	if err := cl.Flush(ctx); err != nil || failed.Load() > 0 {
		fmt.Fprintf(os.Stderr, "produce failed: %v (%d records)\n", err, failed.Load())
		os.Exit(1)
	}
	fmt.Printf("sent=%d poison=%d unique=%d elapsed=%.1fs\n", sent, *bad, len(unique), time.Since(start).Seconds())
}
