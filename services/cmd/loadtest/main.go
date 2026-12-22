// Command loadtest measures API latency at a fixed request rate.
//
// Latency is measured from when a request was due, not when it was sent, so a stalled
// server shows up in the tail instead of quietly lowering the rate.
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/yashpy/Market-Data-Lakehouse/services/internal/api"
	"github.com/yashpy/Market-Data-Lakehouse/services/internal/env"
)

func main() {
	rate := flag.Int("rate", 1000, "requests per second")
	dur := flag.Duration("duration", 30*time.Second, "test length")
	workers := flag.Int("workers", 64, "max concurrent requests")
	users := flag.Int("users", 1000, "distinct users to query as")
	maxP99 := flag.Duration("max-p99", 0, "fail if p99 is above this (0 = report only)")
	flag.Parse()

	auth, err := api.NewAuth(os.Getenv("JWT_SECRET"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	tokens := make([]string, *users)
	for i := range tokens {
		if tokens[i], err = auth.Token(fmt.Sprintf("u-%d", i+1), time.Hour); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	url := env.Or("API_URL", "http://localhost:8080") + "/v1/recommendations"
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers},
	}

	total := int(float64(*rate) * dur.Seconds())
	gap := time.Second / time.Duration(*rate)
	lat := make([]time.Duration, total)
	ok := make([]bool, total)
	jobs := make(chan int, total)
	start := time.Now().Add(50 * time.Millisecond)
	due := func(i int) time.Time { return start.Add(time.Duration(i) * gap) }

	var wg sync.WaitGroup
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				req, _ := http.NewRequest(http.MethodGet, url, nil)
				req.Header.Set("Authorization", "Bearer "+tokens[i%len(tokens)])
				if resp, err := client.Do(req); err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					ok[i] = err == nil && resp.StatusCode == http.StatusOK
				}
				lat[i] = time.Since(due(i))
			}
		}()
	}
	for i := range total {
		time.Sleep(time.Until(due(i)))
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	errs := 0
	for _, v := range ok {
		if !v {
			errs++
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	q := func(p float64) time.Duration { return lat[int(p*float64(total-1))] }
	fmt.Printf("requests=%d errors=%d rate=%.0f/s p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
		total, errs, float64(total)/elapsed.Seconds(), ms(q(.50)), ms(q(.95)), ms(q(.99)), ms(q(1)))
	if errs > 0 || (*maxP99 > 0 && q(.99) > *maxP99) {
		os.Exit(1)
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
