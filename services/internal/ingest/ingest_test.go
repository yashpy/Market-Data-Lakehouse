package ingest_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/ingest"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/store"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/tick"
)

var (
	t0    = "2026-05-01T13:00:00Z"
	older = "2026-05-01T12:59:00Z"
)

func setup(t *testing.T, msgs ...string) (ingest.Config, *store.Store) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "ticks", "ticks.dlq"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.DefaultProduceTopic("ticks"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for _, m := range msgs {
		r := &kgo.Record{Key: []byte("AAPL"), Value: []byte(m)}
		if err := cl.ProduceSync(context.Background(), r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { rdb.Close() })
	return ingest.Config{
		Brokers: c.ListenAddrs(), Topic: "ticks", Group: "g",
		LandingDir: t.TempDir(), IdleExit: 2 * time.Second,
	}, store.New(rdb)
}

func msg(at, price string) string {
	return `{"symbol":"AAPL","event_time":"` + at + `","price":` + price + `}`
}

func landed(t *testing.T, dir string) (out []tick.Landed) {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	for _, f := range files {
		fh, err := os.Open(f)
		if err != nil {
			t.Fatal(err)
		}
		for sc := bufio.NewScanner(fh); sc.Scan(); {
			var l tick.Landed
			if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
				t.Fatal(err)
			}
			out = append(out, l)
		}
		fh.Close()
	}
	return out
}

func TestLandsQuarantinesAndCommits(t *testing.T) {
	cfg, db := setup(t, msg(t0, "100"), msg(t0, "101"), "{not json", msg(older, "50"))
	st, err := ingest.Run(context.Background(), cfg, db)
	if err != nil {
		t.Fatal(err)
	}
	if st.Landed != 3 || st.Quarantined != 1 {
		t.Fatalf("stats = %+v", st)
	}
	got := landed(t, cfg.LandingDir)
	if len(got) != 3 || got[0].IngestSeq >= got[1].IngestSeq {
		t.Fatalf("landed = %+v", got)
	}
	// The correction wins and the late tick does not regress the cache.
	p, err := db.Price(context.Background(), "AAPL")
	if err != nil || p.Price != 101 {
		t.Fatalf("price = %+v, %v", p, err)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics("ticks.dlq"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if r := cl.PollFetches(ctx).Records(); len(r) != 1 || string(r[0].Value) != "{not json" {
		t.Fatalf("dlq = %v", r)
	}

	if st, err = ingest.Run(context.Background(), cfg, db); err != nil || st.Landed != 0 {
		t.Fatalf("committed offsets were re-read: %+v, %v", st, err)
	}
}

type brokenCache struct{}

func (brokenCache) UpdatePrices(context.Context, []tick.Landed) error { return errors.New("down") }

func TestFailureReplaysWithSameSequence(t *testing.T) {
	cfg, db := setup(t, msg(t0, "100"), msg(t0, "101"))
	if _, err := ingest.Run(context.Background(), cfg, brokenCache{}); err == nil {
		t.Fatal("expected an error")
	}
	st, err := ingest.Run(context.Background(), cfg, db)
	if err != nil || st.Landed != 2 {
		t.Fatalf("replay = %+v, %v", st, err)
	}
	for _, l := range landed(t, cfg.LandingDir) {
		if want := map[float64]int64{100: 0, 101: 1}[l.Price]; l.IngestSeq != want {
			t.Fatalf("sequence changed on replay: %+v", l)
		}
	}
}

func TestParseRejectsPoison(t *testing.T) {
	for _, raw := range []string{
		`{}`, `[]`, msg("garbage", "1"), msg(t0, "0"), msg(t0, `"x"`), `{"symbol":"A","price":1}`,
	} {
		if _, err := tick.Parse([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
