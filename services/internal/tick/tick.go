// Package tick defines the market tick contract shared by the producer and consumer.
package tick

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Symbols is the demo catalog. It mirrors SECTORS in lakehouse/symbols.py.
var Symbols = []string{
	"AAPL", "MSFT", "GOOG", "NVDA", "META",
	"JPM", "BAC", "GS", "MS", "WFC",
	"XOM", "CVX", "COP", "SLB", "EOG",
	"JNJ", "PFE", "UNH", "MRK", "ABBV",
	"AMZN", "TSLA", "HD", "NKE", "MCD",
}

// Tick is one market event as it travels on Kafka.
type Tick struct {
	Symbol    string    `json:"symbol"`
	EventTime time.Time `json:"event_time"`
	Price     float64   `json:"price"`
}

// Landed is a tick plus its ingest sequence, as written to the landing zone.
type Landed struct {
	Tick
	IngestSeq int64 `json:"ingest_seq"`
}

// Parse decodes and validates a raw message. Any error means the message is poison.
func Parse(raw []byte) (Tick, error) {
	var t Tick
	if err := json.Unmarshal(raw, &t); err != nil {
		return Tick{}, fmt.Errorf("decode: %w", err)
	}
	switch {
	case t.Symbol == "":
		return Tick{}, errors.New("missing symbol")
	case t.EventTime.IsZero():
		return Tick{}, errors.New("missing event_time")
	case t.Price <= 0:
		return Tick{}, errors.New("price must be positive")
	}
	t.EventTime = t.EventTime.UTC()
	return t, nil
}
