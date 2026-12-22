package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/store"
)

const secret = "test-secret-test-secret-test-secret"

func setup(t *testing.T) (*miniredis.Miniredis, *Auth, http.Handler) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { rdb.Close() })
	auth, err := NewAuth(secret)
	if err != nil {
		t.Fatal(err)
	}
	mr.HSet("price:AAPL", "ts", "1777640400000000", "seq", "1", "price", "101.5")
	mr.Set("recs:user:u-1", `[{"symbol":"AAPL","score":2},{"symbol":"MSFT","score":1}]`)
	mr.Set("recs:popular", `[{"symbol":"NVDA","score":9}]`)
	return mr, auth, Handler(store.New(rdb), auth)
}

func get(h http.Handler, path, token string) (int, map[string]any) {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	return w.Code, body
}

func token(t *testing.T, a *Auth, user string, ttl time.Duration) string {
	t.Helper()
	tok, err := a.Token(user, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestRejectsBadTokens(t *testing.T) {
	_, auth, h := setup(t)
	other, _ := NewAuth(strings.Repeat("x", 32))
	none, _ := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		Subject: "u-1", Issuer: issuer, Audience: jwt.ClaimStrings{audience},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	noExp, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject: "u-1", Issuer: issuer, Audience: jwt.ClaimStrings{audience},
	}).SignedString([]byte(secret))
	for name, tok := range map[string]string{
		"missing": "", "garbage": "abc", "alg none": none, "no expiry": noExp,
		"expired":      token(t, auth, "u-1", -time.Minute),
		"wrong secret": token(t, other, "u-1", time.Hour),
		"no subject":   token(t, auth, "", time.Hour),
	} {
		if code, _ := get(h, "/v1/recommendations", tok); code != http.StatusUnauthorized {
			t.Errorf("%s: got %d", name, code)
		}
	}
}

func TestShortSecretRefused(t *testing.T) {
	if _, err := NewAuth("short"); err == nil {
		t.Fatal("expected an error")
	}
}

func TestRecommendations(t *testing.T) {
	_, auth, h := setup(t)
	code, body := get(h, "/v1/recommendations?limit=2", token(t, auth, "u-1", time.Hour))
	recs, _ := body["recommendations"].([]any)
	if code != 200 || body["personalized"] != true || len(recs) != 2 {
		t.Fatalf("%d %v", code, body)
	}
	if recs[0].(map[string]any)["price"] != 101.5 {
		t.Fatalf("latest price missing: %v", recs[0])
	}
	if _, has := recs[1].(map[string]any)["price"]; has {
		t.Fatalf("unknown price should be omitted: %v", recs[1])
	}

	code, body = get(h, "/v1/recommendations", token(t, auth, "new-user", time.Hour))
	if code != 200 || body["personalized"] != false {
		t.Fatalf("cold start: %d %v", code, body)
	}
	if code, _ = get(h, "/v1/recommendations?limit=99", token(t, auth, "u-1", time.Hour)); code != 400 {
		t.Fatalf("limit: %d", code)
	}
}

func TestPriceAndHealth(t *testing.T) {
	mr, auth, h := setup(t)
	tok := token(t, auth, "u-1", time.Hour)
	if code, body := get(h, "/v1/prices/aapl", tok); code != 200 || body["price"] != 101.5 {
		t.Fatalf("%d %v", code, body)
	}
	if code, _ := get(h, "/v1/prices/ZZZ", tok); code != 404 {
		t.Fatalf("unknown symbol: %d", code)
	}
	mr.Close()
	if code, _ := get(h, "/readyz", ""); code != 503 {
		t.Fatalf("readyz with redis down: %d", code)
	}
	if code, _ := get(h, "/healthz", ""); code != 200 {
		t.Fatalf("healthz with redis down: %d", code)
	}
}
