// Package ingest consumes ticks from Kafka and lands them for the warehouse load.
//
// Delivery is at least once: a batch is landed durably, then the price cache is updated,
// and only then are offsets committed. A crash in between replays the batch. Replays are
// harmless because ingest_seq is the Kafka offset: the same message always carries the same
// sequence, and the curated model keeps one row per business key.
//
// Ticks are keyed by symbol, so all versions of a (symbol, event_time) live in one partition
// and their offsets are comparable. Changing the partition count breaks that ordering.
package ingest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/tick"
)

// PriceCache receives each landed batch.
type PriceCache interface {
	UpdatePrices(ctx context.Context, ticks []tick.Landed) error
}

// Config controls a consumer.
type Config struct {
	Brokers    []string
	Topic      string
	Group      string
	LandingDir string
	// IdleExit stops the consumer after this long without messages. Zero runs forever.
	IdleExit time.Duration
}

// DLQ is the dead-letter topic for a topic.
func DLQ(topic string) string { return topic + ".dlq" }

// Stats counts what one run did.
type Stats struct{ Landed, Quarantined int64 }

// Run consumes until ctx is cancelled, the topic goes idle, or an error occurs.
func Run(ctx context.Context, cfg Config, cache PriceCache) (Stats, error) {
	var st Stats
	if err := os.MkdirAll(cfg.LandingDir, 0o755); err != nil {
		return st, err
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), // no partition moves while a batch is in flight
		kgo.FetchMinBytes(1<<20),   // fewer, larger landing files under load
		kgo.FetchMaxWait(time.Second),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return st, err
	}
	defer cl.CloseAllowingRebalance()

	last := time.Now()
	for {
		pollCtx, cancel := context.WithTimeout(ctx, time.Second)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return st, nil
		}
		for _, fe := range fetches.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) {
				return st, fmt.Errorf("fetch %s/%d: %w", fe.Topic, fe.Partition, fe.Err)
			}
		}
		if fetches.NumRecords() == 0 {
			cl.AllowRebalance()
			if cfg.IdleExit > 0 && time.Since(last) > cfg.IdleExit {
				return st, nil
			}
			continue
		}
		last = time.Now()

		var batchErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if batchErr != nil || len(p.Records) == 0 {
				return
			}
			landed, bad, err := handle(ctx, cl, cfg, cache, p.Records)
			if err != nil {
				batchErr = err
				return
			}
			st.Landed += landed
			st.Quarantined += bad
		})
		if batchErr != nil {
			return st, batchErr // offsets not committed: the batch is replayed on restart
		}
		if err := cl.CommitRecords(ctx, fetches.Records()...); err != nil {
			return st, fmt.Errorf("commit: %w", err)
		}
		cl.AllowRebalance()
	}
}

func handle(ctx context.Context, cl *kgo.Client, cfg Config, cache PriceCache, recs []*kgo.Record) (landed, bad int64, err error) {
	ticks := make([]tick.Landed, 0, len(recs))
	var poison []*kgo.Record
	for _, r := range recs {
		t, err := tick.Parse(r.Value)
		if err != nil {
			slog.Warn("quarantined", "partition", r.Partition, "offset", r.Offset, "reason", err)
			poison = append(poison, &kgo.Record{
				Topic: DLQ(cfg.Topic), Key: r.Key, Value: r.Value,
				Headers: []kgo.RecordHeader{{Key: "reason", Value: []byte(err.Error())}},
			})
			continue
		}
		ticks = append(ticks, tick.Landed{Tick: t, IngestSeq: r.Offset})
	}
	if len(poison) > 0 {
		if err := cl.ProduceSync(ctx, poison...).FirstErr(); err != nil {
			return 0, 0, fmt.Errorf("dead letter: %w", err)
		}
	}
	if len(ticks) > 0 {
		first, last := recs[0], recs[len(recs)-1]
		name := fmt.Sprintf("%s-%d-%012d-%012d.jsonl", cfg.Topic, first.Partition, first.Offset, last.Offset)
		if err := writeFile(filepath.Join(cfg.LandingDir, name), ticks); err != nil {
			return 0, 0, fmt.Errorf("land: %w", err)
		}
		if err := cache.UpdatePrices(ctx, ticks); err != nil {
			return 0, 0, err
		}
	}
	return int64(len(ticks)), int64(len(poison)), nil
}

// writeFile is atomic: the loader never sees a partial file.
func writeFile(path string, ticks []tick.Landed) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(f.Name())
		}
	}()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, t := range ticks {
		if err = enc.Encode(t); err != nil {
			return err
		}
	}
	if err = w.Flush(); err != nil {
		return err
	}
	if err = f.Chmod(0o644); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
