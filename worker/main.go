package main

import (
	"context"
	"expvar"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type Msg struct {
	shard   int
	payload []byte
}

var (
	recvTotal  = expvar.NewInt("recv_total")
	enqTotal   = expvar.NewInt("enq_total")
	dropTotal  = expvar.NewInt("drop_total")
	respTotal  = expvar.NewInt("resp_total")
	queueDepth = expvar.NewInt("queue_depth")
	badTopic   = expvar.NewInt("bad_topic_total")
	badPayload = expvar.NewInt("bad_payload_total")
	lastErr    = expvar.NewString("last_err")
	upSince    = expvar.NewString("up_since")
)

type Config struct {
	Broker      string
	Sub         string
	QoS         byte
	Workers     int
	QueueCap    int
	Mode        string // health|sleep|cpu
	SleepMs     int
	CPUWork     int
	MetricsPort int
	PPROFPort   int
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
	qos := getenvInt("MQTT_QOS", 0)
	if qos < 0 {
		qos = 0
	}
	if qos > 2 {
		qos = 2
	}
	return Config{
		Broker:      getenvStr("MQTT_BROKER", "tcp://127.0.0.1:1883"),
		Sub:         getenvStr("MQTT_SUB", "req/+"),
		QoS:         byte(qos),
		Workers:     getenvInt("WORKERS", runtime.GOMAXPROCS(0)),
		QueueCap:    getenvInt("QUEUE_CAP", 200000),
		Mode:        getenvStr("MODE", "health"),
		SleepMs:     getenvInt("SLEEP_MS", 2),
		CPUWork:     getenvInt("CPU_WORK", 2000),
		MetricsPort: getenvInt("METRICS_PORT", 8080),
		PPROFPort:   getenvInt("PPROF_PORT", 6060),
	}
}

func cpuBurn(n int) {
	x := 1
	for i := 0; i < n; i++ {
		x = (x*1103515245 + 12345) & 0x7fffffff
	}
	_ = x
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

// topic format: "req/{shard}"
func parseReqShard(topic string) (int, bool) {
	parts := strings.Split(topic, "/")
	if len(parts) != 2 || parts[0] != "req" {
		return 0, false
	}
	n, err := strconv.Atoi(parts[1])
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func main() {
	cfg := loadCfg()
	upSince.Set(time.Now().Format(time.RFC3339))
	log.Printf("worker cfg: broker=%s sub=%s qos=%d workers=%d queue=%d mode=%s",
		cfg.Broker, cfg.Sub, cfg.QoS, cfg.Workers, cfg.QueueCap, cfg.Mode)

	// metrics
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/debug/vars", expvar.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
		addr := fmt.Sprintf(":%d", cfg.MetricsPort)
		log.Printf("worker metrics: http://localhost%s/debug/vars", addr)
		_ = http.ListenAndServe(addr, mux)
	}()

	// pprof
	go func() {
		addr := fmt.Sprintf(":%d", cfg.PPROFPort)
		log.Printf("worker pprof:   http://localhost%s/debug/pprof/", addr)
		_ = http.ListenAndServe(addr, nil)
	}()

	ctx := context.Background()
	q := make(chan Msg, cfg.QueueCap)

	opts := mqtt.NewClientOptions().
		AddBroker(cfg.Broker).
		SetClientID("worker-1").
		SetAutoReconnect(true).
		SetOrderMatters(false)

	client := mqtt.NewClient(opts)
	if t := client.Connect(); t.Wait() && t.Error() != nil {
		lastErr.Set(t.Error().Error())
		log.Fatal(t.Error())
	}

	// publish helper
	publish := func(topic string, payload []byte) {
		token := client.Publish(topic, 0, false, payload)
		token.Wait()
		if err := token.Error(); err != nil {
			lastErr.Set(err.Error())
		} else {
			respTotal.Add(1)
		}
	}

	// worker pool
	for i := 0; i < cfg.Workers; i++ {
		go func(id int) {
			for {
				select {
				case <-ctx.Done():
					return
				case m := <-q:
					// simulate work
					switch cfg.Mode {
					case "sleep":
						time.Sleep(time.Duration(cfg.SleepMs) * time.Millisecond)
					case "cpu":
						cpuBurn(cfg.CPUWork)
					default:
						// health: no-op
					}

					clientID, sentNs, ok := parsePayload(m.payload)
					if !ok || clientID == "" {
						badPayload.Add(1)
						continue
					}

					// RESP TOPIC THEO SHARD: resp/{shard}
					respTopic := fmt.Sprintf("resp/%d", m.shard)

					// payload giữ nguyên: clientId|sentNs (loadgen sẽ filter theo clientId)
					respPayload := []byte(fmt.Sprintf("%s|%d", clientID, sentNs))
					publish(respTopic, respPayload)
				}
			}
		}(i)
	}

	// subscribe handler (enqueue nhanh)
	handler := func(_ mqtt.Client, msg mqtt.Message) {
		sh, ok := parseReqShard(msg.Topic())
		if !ok {
			badTopic.Add(1)
			return
		}
		recvTotal.Add(1)
		m := Msg{shard: sh, payload: msg.Payload()}

		select {
		case q <- m:
			enqTotal.Add(1)
		default:
			dropTotal.Add(1)
		}
		queueDepth.Set(int64(len(q)))
	}

	if t := client.Subscribe(cfg.Sub, cfg.QoS, handler); t.Wait() && t.Error() != nil {
		lastErr.Set(t.Error().Error())
		log.Fatal(t.Error())
	}

	log.Printf("worker subscribed OK")
	select {}
}
