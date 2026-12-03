package main

import (
	"bruit/bruit/clients/kraken/types"
	web "bruit/bruit/clients/kraken/web_socket_client"
	"bruit/bruit/settings"
	"bruit/bruit/ws_client"
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

type Stats struct {
	Samples int     `json:"samples"`
	Mean    float64 `json:"mean_ns"`
	P50     int64   `json:"p50_ns"`
	P95     int64   `json:"p95_ns"`
	P99     int64   `json:"p99_ns"`
	Max     int64   `json:"max_ns"`
}

func stats(s []int64) Stats {
	if len(s) == 0 {
		return Stats{}
	}
	v := append([]int64(nil), s...)
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	var sum float64
	for _, n := range v {
		sum += float64(n)
	}
	q := func(p float64) int64 { return v[int(math.Ceil(float64(len(v))*p))-1] }
	return Stats{len(v), sum / float64(len(v)), q(.5), q(.95), q(.99), v[len(v)-1]}
}

type Result struct {
	Mode       string         `json:"mode"`
	GoVersion  string         `json:"go_version"`
	Depth      int            `json:"depth"`
	Symbols    []string       `json:"symbols"`
	Recording  bool           `json:"recording"`
	Messages   int            `json:"messages"`
	Counts     map[string]int `json:"events_by_symbol"`
	Seconds    float64        `json:"seconds"`
	Processing Stats          `json:"processing"`
	Delivery   Stats          `json:"delivery"`
	GCCycles   uint32         `json:"gc_cycles"`
}
type Record struct {
	Kind       string          `json:"kind"`
	Generation uint64          `json:"generation"`
	ReceivedMS int64           `json:"received_ms"`
	Message    json.RawMessage `json:"message,omitempty"`
}
type Recorder struct {
	q    chan Record
	done chan error
}

func newRecorder(path string) (*Recorder, error) {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return nil, e
	}
	r := &Recorder{make(chan Record, 1024), make(chan error, 1)}
	go func() {
		defer f.Close()
		w := bufio.NewWriterSize(f, 8192)
		var err error
		for rec := range r.q {
			if err != nil {
				continue
			}
			var b []byte
			b, err = json.Marshal(rec)
			if err == nil {
				_, err = w.Write(append(b, '\n'))
			}
		}
		if err == nil {
			err = w.Flush()
		}
		if err == nil {
			err = f.Sync()
		}
		r.done <- err
	}()
	return r, nil
}
func (r *Recorder) push(rec Record) error {
	select {
	case r.q <- rec:
		return nil
	default:
		return errors.New("recording queue full")
	}
}
func (r *Recorder) finish() error { close(r.q); return <-r.done }
func load(path string, symbols []string) ([][]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 65536), 8*1024*1024)
	wanted := map[string]bool{}
	ready := map[string]bool{}
	for _, s := range symbols {
		wanted[s] = true
	}
	var frames [][]byte
	for scan.Scan() {
		var rec Record
		if e = json.Unmarshal(scan.Bytes(), &rec); e != nil {
			return nil, e
		}
		if rec.Kind != "message" {
			continue
		}
		var h struct {
			Channel string
			Type    string
			Data    []struct{ Symbol string }
		}
		if e = json.Unmarshal(rec.Message, &h); e != nil {
			return nil, e
		}
		if h.Channel != "book" {
			continue
		}
		if len(h.Data) != 1 {
			return nil, errors.New("unsupported data batch")
		}
		s := h.Data[0].Symbol
		if !wanted[s] {
			continue
		}
		if h.Type == "snapshot" {
			ready[s] = true
		}
		if !ready[s] {
			return nil, errors.New("update before snapshot")
		}
		frames = append(frames, append([]byte(nil), rec.Message...))
	}
	if e = scan.Err(); e != nil {
		return nil, e
	}
	if len(frames) == 0 || len(ready) != len(wanted) {
		return nil, errors.New("missing requested snapshot")
	}
	return frames, nil
}
func core(path string, symbols []string, updates int) (Result, error) {
	frames, e := load(path, symbols)
	if e != nil {
		return Result{}, e
	}
	client := &web.WebSocketClient{}
	client.InitBook()
	books := make(chan types.BookRespV2UpdateJSON, 1)
	errs := make(chan error, 1)
	times := make([]int64, 0, updates)
	counts := map[string]int{}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	total := time.Now()
	for i := 0; i < updates; i++ {
		if i%len(frames) == 0 {
			client.InitBook()
		}
		start := time.Now()
		client.ComparisonReceivedAt = start
		client.BookJsonDecoder(frames[i%len(frames)], settings.LoggingSettings{}, books, errs, 10)
		select {
		case err := <-errs:
			return Result{}, fmt.Errorf("invalid book at update %d: %w", i, err)
		default:
		}
		select {
		case b := <-books:
			counts[b.Symbol]++
		default:
			return Result{}, fmt.Errorf("no book emitted at update %d", i)
		}
		times = append(times, time.Since(start).Nanoseconds())
	}
	seconds := time.Since(total).Seconds()
	runtime.ReadMemStats(&after)
	return Result{Mode: "core", GoVersion: runtime.Version(), Depth: 10, Symbols: symbols, Messages: updates, Counts: counts, Seconds: seconds, Processing: stats(times), GCCycles: after.NumGC - before.NumGC}, nil
}
func live(symbols []string, seconds int, path string) (Result, error) {
	client := &web.WebSocketClient{}
	client.InitBook()
	books := make(chan types.BookRespV2UpdateJSON, 1024)
	errs := make(chan error, 1)
	delivery := make([]int64, 0, 100000)
	processing := make([]int64, 0, 100000)
	counts := map[string]int{}
	consumerDone := make(chan struct{})
	failure := make(chan error, 1)
	fail := func(err error) {
		select {
		case failure <- err:
		default:
		}
	}
	go func() {
		defer close(consumerDone)
		for b := range books {
			delivery = append(delivery, time.Since(b.ComparisonReceivedAt).Nanoseconds())
			counts[b.Symbol]++
		}
	}()
	errorDone := make(chan struct{})
	go func() {
		defer close(errorDone)
		for err := range errs {
			fail(err)
		}
	}()
	var rec *Recorder
	var err error
	if path != "" {
		rec, err = newRecorder(path)
		if err != nil {
			close(books)
			close(errs)
			<-consumerDone
			<-errorDone
			return Result{}, err
		}
		_ = rec.push(Record{Kind: "connected", Generation: 1, ReceivedMS: time.Now().UnixMilli()})
	}
	var mu sync.Mutex
	stopped := false
	messages := 0
	socket := ws_client.New("wss://ws.kraken.com/v2")
	socket.Timeout = 15 * time.Second
	socket.OnConnected = func(*ws_client.Socket) {}
	socket.OnTextMessage = func(message []byte, _ *ws_client.Socket) {
		start := time.Now()
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return
		}
		messages++
		if rec != nil {
			if !json.Valid(message) {
				fail(errors.New("invalid frame JSON"))
				return
			}
			if err := rec.push(Record{Kind: "message", Generation: 1, ReceivedMS: start.UnixMilli(), Message: append(json.RawMessage(nil), message...)}); err != nil {
				fail(err)
				return
			}
		}
		client.ComparisonReceivedAt = start
		client.BookJsonDecoder(message, settings.LoggingSettings{}, books, errs, 10)
		processing = append(processing, time.Since(start).Nanoseconds())
	}
	disconnected := make(chan error, 1)
	socket.OnDisconnected = func(e error, _ *ws_client.Socket) {
		select {
		case disconnected <- e:
		default:
		}
	}
	total := time.Now()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	socket.Connect()
	if !socket.GetIsConnected() {
		err = errors.New("could not connect")
	}
	if err == nil {
		data, _ := json.Marshal(map[string]any{"method": "subscribe", "params": map[string]any{"channel": "book", "symbol": symbols, "depth": 10, "snapshot": true}, "req_id": 1})
		err = socket.SendBinary(data)
	}
	if err == nil {
		timer := time.NewTimer(time.Duration(seconds) * time.Second)
		select {
		case <-timer.C:
		case err = <-failure:
		case e := <-disconnected:
			err = fmt.Errorf("unexpected disconnect: %v", e)
		}
		timer.Stop()
	}
	mu.Lock()
	stopped = true
	mu.Unlock()
	if socket.Conn != nil {
		socket.Close()
	}
	close(books)
	close(errs)
	<-consumerDone
	<-errorDone
	if rec != nil {
		if e := rec.push(Record{Kind: "disconnected", Generation: 1, ReceivedMS: time.Now().UnixMilli()}); e != nil && err == nil {
			err = e
		}
		if e := rec.finish(); e != nil && err == nil {
			err = e
		}
	}
	runtime.ReadMemStats(&after)
	if err == nil {
		for _, s := range symbols {
			if counts[s] == 0 {
				err = fmt.Errorf("no events for %s", s)
			}
		}
	}
	return Result{Mode: "live", GoVersion: runtime.Version(), Depth: 10, Symbols: symbols, Recording: rec != nil, Messages: messages, Counts: counts, Seconds: time.Since(total).Seconds(), Processing: stats(processing), Delivery: stats(delivery), GCCycles: after.NumGC - before.NumGC}, err
}
func main() {
	mode := flag.String("mode", "core", "core or live")
	capture := flag.String("capture", "", "capture envelope JSONL")
	syms := flag.String("symbols", "BTC/USD,ETH/USD", "symbols")
	updates := flag.Int("updates", 100000, "core iterations")
	seconds := flag.Int("seconds", 60, "live duration")
	record := flag.String("record", "", "new recording output")
	flag.Parse()
	if *updates <= 0 || *seconds <= 0 {
		fmt.Fprintln(os.Stderr, "positive bounds required")
		os.Exit(1)
	}
	log.SetOutput(io.Discard)
	symbols := strings.Split(*syms, ",")
	var r Result
	var e error
	if *mode == "core" {
		r, e = core(*capture, symbols, *updates)
	} else if *mode == "live" {
		r, e = live(symbols, *seconds, *record)
	} else {
		e = errors.New("unknown mode")
	}
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if e = out.Encode(r); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
