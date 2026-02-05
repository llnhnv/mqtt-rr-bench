package main

import (
	"expvar"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

var (
	upSince        = expvar.NewString("up_since")
	sentTotal      = expvar.NewInt("sent_total")
	recvMatchTotal = expvar.NewInt("recv_match_total")   // response đúng client
	recvIgnoreTot  = expvar.NewInt("recv_ignore_total")  // response của client khác cùng shard
	pubErrTotal    = expvar.NewInt("pub_err_total")
	connRetryTot   = expvar.NewInt("conn_retry_total")
	subRetryTot    = expvar.NewInt("sub_retry_total")
	latP50Us       = expvar.NewInt("lat_p50_us")
	latP95Us       = expvar.NewInt("lat_p95_us")
	latP99Us       = expvar.NewInt("lat_p99_us")
	inflightTot    = expvar.NewInt("inflight_total")
	lastErr        = expvar.NewString("last_err")
)

type Config struct {
	Broker               string
	Clients              int
	Shards               int
	IntervalMs           int
	ReqQoS               byte
	RespQoS              byte
	WarmupSec            int
	DurationSec          int
	MetricsPort          int
	MaxInflightPerClient int

	ClientIDPrefix string

	// ramp-up + retry knobs
	ConnectRetries    int
	ConnectBackoffMs  int
	SubRetries        int
	SubBackoffMs      int
	ConnectSleepEvery int
	ConnectSleepMs    int
}

func getenvInt(k string, def int) int {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvStr(k, def string) string {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	return v
}

func loadCfg() Config {
	reqQ := getenvInt("REQ_QOS", 0)
	if reqQ < 0 {
		reqQ = 0
	}
	if reqQ > 2 {
		reqQ = 2
	}
	respQ := getenvInt("RESP_QOS", 0)
	if respQ < 0 {
		respQ = 0
	}
	if respQ > 2 {
		respQ = 2
	}

	prefix := getenvStr("CLIENT_ID_PREFIX", "")
	if prefix == "" {
		h, _ := os.Hostname()
		prefix = h
	}

	return Config{
		Broker:               getenvStr("MQTT_BROKER", "tcp://127.0.0.1:1883"),
		Clients:              getenvInt("CLIENTS", 20000),
		Shards:               getenvInt("SHARDS", 128),
		IntervalMs:           getenvInt("INTERVAL_MS", 1000),
		ReqQoS:               byte(reqQ),
		RespQoS:              byte(respQ),
		WarmupSec:            getenvInt("WARMUP_SEC", 5),
		DurationSec:          getenvInt("DURATION_SEC", 60),
		MetricsPort:          getenvInt("METRICS_PORT", 8090),
		MaxInflightPerClient: getenvInt("MAX_INFLIGHT_PER_CLIENT", 1),
		ClientIDPrefix:       prefix,

		ConnectRetries:    getenvInt("CONNECT_RETRIES", 10),
		ConnectBackoffMs:  getenvInt("CONNECT_BACKOFF_MS", 200),
		SubRetries:        getenvInt("SUB_RETRIES", 10),
		SubBackoffMs:      getenvInt("SUB_BACKOFF_MS", 200),
		ConnectSleepEvery: getenvInt("CONNECT_SLEEP_EVERY", 200),
		ConnectSleepMs:    getenvInt("CONNECT_SLEEP_MS", 5),
	}
}

type latWindow struct {
	buf []int64
	n   int64
}

func newLatWindow(size int) *latWindow { return &latWindow{buf: make([]int64, size)} }

func (w *latWindow) add(us int64) {
	i := atomic.AddInt64(&w.n, 1) - 1
	w.buf[i%int64(len(w.buf))] = us
}

func (w *latWindow) snapshot() (p50, p95, p99 int64) {
	tmp := make([]int64, 0, len(w.buf))
	for i := range w.buf {
		v := atomic.LoadInt64(&w.buf[i])
		if v > 0 {
			tmp = append(tmp, v)
		}
	}
	if len(tmp) == 0 {
		return 0, 0, 0
	}
	// insertion sort
	for i := 1; i < len(tmp); i++ {
		x := tmp[i]
		j := i - 1
		for j >= 0 && tmp[j] > x {
			tmp[j+1] = tmp[j]
			j--
		}
		tmp[j+1] = x
	}
	idx := func(p float64) int {
		k := int(float64(len(tmp)-1) * p)
		if k < 0 {
			k = 0
		}
		if k >= len(tmp) {
			k = len(tmp) - 1
		}
		return k
	}
	return tmp[idx(0.50)], tmp[idx(0.95)], tmp[idx(0.99)]
}

func shardOf(s string, shards int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return int(h.Sum32() % uint32(shards))
}

// payload format: "clientId|sentUnixNano"
func parsePayload(p []byte) (clientID string, sentNs int64, ok bool) {
	parts := strings.SplitN(string(p), "|", 2)
	if len(parts) != 2 {
		return "", 0, false
	}
	clientID = parts[0]
	n, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return clientID, n, true
}

type clientState struct {
	id       string
	shard    int
	c        mqtt.Client
	inflight int32
}

func connectWithRetry(c mqtt.Client, retries int, backoff time.Duration) error {
	var err error
	for i := 0; i <= retries; i++ {
		t := c.Connect()
		t.Wait()
		err = t.Error()
		if err == nil {
			return nil
		}
		connRetryTot.Add(1)
		time.Sleep(backoff * time.Duration(1+i)) // linear backoff
	}
	return err
}

func subscribeWithRetry(c mqtt.Client, topic string, qos byte, cb mqtt.MessageHandler, retries int, backoff time.Duration) error {
	var err error
	for i := 0; i <= retries; i++ {
		t := c.Subscribe(topic, qos, cb)
		t.Wait()
		err = t.Error()
		if err == nil {
			return nil
		}
		subRetryTot.Add(1)
		time.Sleep(backoff * time.Duration(1+i))
	}
	return err
}

func main() {
	cfg := loadCfg()
	upSince.Set(time.Now().Format(time.RFC3339))
	log.Printf("loadgen cfg: broker=%s prefix=%s clients=%d shards=%d interval=%dms duration=%ds",
		cfg.Broker, cfg.ClientIDPrefix, cfg.Clients, cfg.Shards, cfg.IntervalMs, cfg.DurationSec)

	// metrics
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/debug/vars", expvar.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
		addr := fmt.Sprintf(":%d", cfg.MetricsPort)
		log.Printf("loadgen metrics: http://localhost%s/debug/vars", addr)
		_ = http.ListenAndServe(addr, mux)
	}()

	latWin := newLatWindow(20000)

	start := time.Now()
	warmupUntil := start.Add(time.Duration(cfg.WarmupSec) * time.Second)
	stopAt := start.Add(time.Duration(cfg.DurationSec) * time.Second)

	states := make([]*clientState, 0, cfg.Clients)

	// connect + subscribe (ramp-up)
	for i := 0; i < cfg.Clients; i++ {
		id := fmt.Sprintf("%s-c-%d", cfg.ClientIDPrefix, i)
		sh := shardOf(id, cfg.Shards)

		opts := mqtt.NewClientOptions().
			AddBroker(cfg.Broker).
			SetClientID(id).
			SetAutoReconnect(true).
			SetOrderMatters(false).
			SetConnectTimeout(8 * time.Second)

		c := mqtt.NewClient(opts)

		if err := connectWithRetry(c, cfg.ConnectRetries, time.Duration(cfg.ConnectBackoffMs)*time.Millisecond); err != nil {
			lastErr.Set(err.Error())
			log.Printf("connect %s: %v", id, err)
			continue // không exit cả process
		}

		// SUB theo shard: resp/{shard}
		respTopic := fmt.Sprintf("resp/%d", sh)

		// callback filter theo clientId
		cb := func(_ mqtt.Client, msg mqtt.Message) {
			clientID, sentNs, ok := parsePayload(msg.Payload())
			if !ok {
				return
			}
			if clientID != id {
				recvIgnoreTot.Add(1)
				return
			}
			recvMatchTotal.Add(1)
			us := (time.Now().UnixNano() - sentNs) / 1000
			if time.Now().After(warmupUntil) {
				latWin.add(us)
			}
		}

		if err := subscribeWithRetry(c, respTopic, cfg.RespQoS, cb, cfg.SubRetries, time.Duration(cfg.SubBackoffMs)*time.Millisecond); err != nil {
			lastErr.Set(err.Error())
			log.Printf("sub %s topic=%s: %v", id, respTopic, err)
			c.Disconnect(200)
			continue
		}

		states = append(states, &clientState{id: id, shard: sh, c: c})

		// ramp-up: giảm burst connect/sub
		if cfg.ConnectSleepEvery > 0 && (i+1)%cfg.ConnectSleepEvery == 0 {
			time.Sleep(time.Duration(cfg.ConnectSleepMs) * time.Millisecond)
		}

		if (i+1)%5000 == 0 {
			log.Printf("connected+sub %d/%d", i+1, cfg.Clients)
		}
	}

	// publish scheduler
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	baseInterval := time.Duration(cfg.IntervalMs) * time.Millisecond

	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()

	lastPct := time.Now()
	for time.Now().Before(stopAt) {
		<-tick.C
		now := time.Now()

		// update percentiles mỗi ~2s
		if now.Sub(lastPct) >= 2*time.Second {
			p50, p95, p99 := latWin.snapshot()
			latP50Us.Set(p50)
			latP95Us.Set(p95)
			latP99Us.Set(p99)
			lastPct = now
		}

		if len(states) == 0 {
			continue
		}

		// số client gửi trong tick để tổng rate ~ clients/interval
		want := int(float64(len(states)) * (float64(200*time.Millisecond) / float64(baseInterval)))
		if want < 1 {
			want = 1
		}
		if want > len(states) {
			want = len(states)
		}

		for j := 0; j < want; j++ {
			st := states[rng.Intn(len(states))]

			if atomic.LoadInt32(&st.inflight) >= int32(cfg.MaxInflightPerClient) {
				inflightTot.Add(1)
				continue
			}
			atomic.AddInt32(&st.inflight, 1)

			reqTopic := fmt.Sprintf("req/%d", st.shard)
			sentNs := time.Now().UnixNano()
			payload := []byte(fmt.Sprintf("%s|%d", st.id, sentNs))

			token := st.c.Publish(reqTopic, cfg.ReqQoS, false, payload)

			go func(tok mqtt.Token, st2 *clientState) {
				tok.Wait()
				if err := tok.Error(); err != nil {
					lastErr.Set(err.Error())
					pubErrTotal.Add(1)
				} else {
					sentTotal.Add(1)
				}
				atomic.AddInt32(&st2.inflight, -1)
			}(token, st)
		}
	}

	log.Printf("done. sent=%s recv_match=%s recv_ignore=%s p95_us=%s",
		sentTotal.String(), recvMatchTotal.String(), recvIgnoreTot.String(), latP95Us.String())

	select {}
}
