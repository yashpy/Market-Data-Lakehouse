// Package api serves latest prices and per-user recommendations from Redis.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/store"
)

const (
	defaultLimit = 5
	maxLimit     = 20
	readTimeout  = 500 * time.Millisecond
)

// Reader is the read model the API needs.
type Reader interface {
	Ping(ctx context.Context) error
	Price(ctx context.Context, symbol string) (store.Price, error)
	Recommendations(ctx context.Context, user string, limit int) ([]store.Recommendation, bool, error)
}

type server struct{ db Reader }

// Handler builds the HTTP routes.
func Handler(db Reader, auth *Auth) http.Handler {
	s := &server{db: db}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /v1/prices/{symbol}", auth.require(s.price))
	mux.Handle("GET /v1/recommendations", auth.require(s.recommendations))
	return mux
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	if err := s.db.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "redis unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *server) price(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	p, err := s.db.Price(ctx, strings.ToUpper(r.PathValue("symbol")))
	if err != nil {
		readError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// recommendations always serves the token's own user, so one user cannot read another's.
func (s *server) recommendations(w http.ResponseWriter, r *http.Request) {
	limit := defaultLimit
	if q := r.URL.Query().Get("limit"); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 1 || n > maxLimit {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 20")
			return
		}
		limit = n
	}
	ctx, cancel := context.WithTimeout(r.Context(), readTimeout)
	defer cancel()
	user, _ := r.Context().Value(userKey{}).(string)
	recs, personalized, err := s.db.Recommendations(ctx, user, limit)
	if err != nil {
		readError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"user_id": user, "personalized": personalized, "recommendations": recs,
	})
}

func readError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	slog.Error("read failed", "err", err)
	writeError(w, http.StatusServiceUnavailable, "read model unavailable")
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
