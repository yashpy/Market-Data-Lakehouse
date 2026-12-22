// Package store is the Redis read model behind the API.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/tick"
)

// ErrNotFound means the key is not in the read model.
var ErrNotFound = errors.New("not found")

// Key layout. lakehouse/publish.py writes the recommendation keys.
const (
	priceKey   = "price:"
	recsKey    = "recs:user:"
	popularKey = "recs:popular"
)

// setIfNewer keeps the latest price by event time, so a late tick never regresses the cache.
var setIfNewer = redis.NewScript(`
local cur = redis.call('HMGET', KEYS[1], 'ts', 'seq')
local ts, seq = tonumber(ARGV[1]), tonumber(ARGV[2])
if cur[1] then
  local cts, cseq = tonumber(cur[1]), tonumber(cur[2])
  if cts > ts or (cts == ts and cseq >= seq) then return 0 end
end
redis.call('HSET', KEYS[1], 'ts', ARGV[1], 'seq', ARGV[2], 'price', ARGV[3])
return 1`)

// Price is the latest known price of a symbol.
type Price struct {
	Symbol    string    `json:"symbol"`
	Price     float64   `json:"price"`
	EventTime time.Time `json:"event_time"`
}

// Recommendation is one ranked symbol for a user, with its latest price when known.
type Recommendation struct {
	Symbol string   `json:"symbol"`
	Score  float64  `json:"score"`
	Price  *float64 `json:"price,omitempty"`
}

// Store reads and writes the Redis read model.
type Store struct{ rdb redis.UniversalClient }

// New wraps a Redis client.
func New(rdb redis.UniversalClient) *Store { return &Store{rdb: rdb} }

// Ping reports whether Redis is reachable.
func (s *Store) Ping(ctx context.Context) error { return s.rdb.Ping(ctx).Err() }

// UpdatePrices applies a batch of ticks. Only the newest tick per symbol is sent.
func (s *Store) UpdatePrices(ctx context.Context, ticks []tick.Landed) error {
	newest := map[string]tick.Landed{}
	for _, t := range ticks {
		cur, ok := newest[t.Symbol]
		if !ok || t.EventTime.After(cur.EventTime) ||
			(t.EventTime.Equal(cur.EventTime) && t.IngestSeq > cur.IngestSeq) {
			newest[t.Symbol] = t
		}
	}
	for sym, t := range newest {
		err := setIfNewer.Run(ctx, s.rdb, []string{priceKey + sym},
			t.EventTime.UnixMicro(), t.IngestSeq, strconv.FormatFloat(t.Price, 'f', -1, 64)).Err()
		if err != nil {
			return fmt.Errorf("update price %s: %w", sym, err)
		}
	}
	return nil
}

// Price returns the latest price of a symbol.
func (s *Store) Price(ctx context.Context, symbol string) (Price, error) {
	vals, err := s.rdb.HMGet(ctx, priceKey+symbol, "ts", "price").Result()
	if err != nil {
		return Price{}, err
	}
	if vals[0] == nil || vals[1] == nil {
		return Price{}, ErrNotFound
	}
	us, err := strconv.ParseInt(vals[0].(string), 10, 64)
	if err != nil {
		return Price{}, err
	}
	p, err := strconv.ParseFloat(vals[1].(string), 64)
	if err != nil {
		return Price{}, err
	}
	return Price{Symbol: symbol, Price: p, EventTime: time.UnixMicro(us).UTC()}, nil
}

// Recommendations returns up to limit symbols for a user. A user with no
// recommendations gets the popular list, reported by personalized=false.
func (s *Store) Recommendations(ctx context.Context, user string, limit int) (recs []Recommendation, personalized bool, err error) {
	vals, err := s.rdb.MGet(ctx, recsKey+user, popularKey).Result()
	if err != nil {
		return nil, false, err
	}
	raw, personalized := vals[0].(string)
	if !personalized {
		var ok bool
		if raw, ok = vals[1].(string); !ok {
			return nil, false, ErrNotFound
		}
	}
	if err := json.Unmarshal([]byte(raw), &recs); err != nil {
		return nil, false, fmt.Errorf("decode recommendations: %w", err)
	}
	if len(recs) > limit {
		recs = recs[:limit]
	}

	pipe := s.rdb.Pipeline()
	prices := make([]*redis.StringCmd, len(recs))
	for i, r := range recs {
		prices[i] = pipe.HGet(ctx, priceKey+r.Symbol, "price")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, false, err
	}
	for i, cmd := range prices {
		if p, err := cmd.Float64(); err == nil {
			recs[i].Price = &p
		}
	}
	return recs, personalized, nil
}
