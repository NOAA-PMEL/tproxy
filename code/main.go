package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	mathrand "math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cloudevents/sdk-go/v2/binding"
	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/oklog/ulid/v2"
	"golang.org/x/crypto/chacha20poly1305"
)

// --- CONFIGURATION ---
type ProxySettings struct {
	Host                 string
	Port                 int
	DaqID                string
	LogLevel             string
	TransmissionRateHz   float64
	MQTTBroker           string
	MQTTPort             int
	MQTTClientID         string
	LocalInterceptTopics string
	BridgeTopicOut       string
	BridgeTopicIn        string
	UnpackTopicPrefix    string
	AESEncryptionKey     string
}

func loadConfig() ProxySettings {
	return ProxySettings{
		Host:                 getEnv("TPROXY_HOST", "0.0.0.0"),
		Port:                 getEnvInt("TPROXY_PORT", 8081),
		DaqID:                getEnv("TPROXY_DAQ_ID", "default"),
		LogLevel:             getEnv("TPROXY_LOG_LEVEL", "INFO"),
		TransmissionRateHz:   getEnvFloat("TPROXY_TRANSMISSION_RATE_HZ", 5.0),
		MQTTBroker:           getEnv("TPROXY_MQTT_BROKER", "mosquitto.default"),
		MQTTPort:             getEnvInt("TPROXY_MQTT_PORT", 1883),
		MQTTClientID:         getEnv("TPROXY_MQTT_CLIENT_ID", fmt.Sprintf("tproxy-%s", generateULID())),
		LocalInterceptTopics: getEnv("TPROXY_LOCAL_INTERCEPT_TOPICS", ""),
		BridgeTopicOut:       getEnv("TPROXY_BRIDGE_TOPIC_OUT", "tproxy/transport/out"),
		BridgeTopicIn:        getEnv("TPROXY_BRIDGE_TOPIC_IN", "tproxy/transport/in"),
		UnpackTopicPrefix:    getEnv("TPROXY_UNPACK_TOPIC_PREFIX", ""),
		AESEncryptionKey:     getEnv("TPROXY_AES_ENCRYPTION_KEY", ""),
	}
}

// --- DATA STRUCTURES ---
type LocalMessage struct {
	T string
	D []byte
}

type PublishRequest struct {
	Topic      string
	Payload    []byte
	Properties *paho.PublishProperties
}

type BatchItem struct {
	T string          `json:"t"`
	D json.RawMessage `json:"d"`
}

type TelemetryProxy struct {
	config         ProxySettings
	cipher         cipher.AEAD
	outboundChan   chan PublishRequest
	inboundChan    chan *paho.Publish
	localBatchChan chan LocalMessage
	backfillChan   chan PublishRequest

	mu                 sync.Mutex
	totalOutboundBytes int
	totalRawBytes      int
	totalInboundBytes  int

	// Running bandwidth usage
	dailyOutboundBytes   int64
	monthlyOutboundBytes int64
	dailyInboundBytes    int64
	monthlyInboundBytes  int64
}

func NewTelemetryProxy(cfg ProxySettings) *TelemetryProxy {
	keyBytes := []byte(cfg.AESEncryptionKey)
	paddedKey := make([]byte, 32)
	copy(paddedKey, keyBytes)

	aead, err := chacha20poly1305.New(paddedKey)
	if err != nil {
		log.Fatalf("Failed to initialize ChaCha20Poly1305: %v", err)
	}

	return &TelemetryProxy{
		config:         cfg,
		cipher:         aead,
		outboundChan:   make(chan PublishRequest, 10),
		inboundChan:    make(chan *paho.Publish, 100),
		localBatchChan: make(chan LocalMessage, 5000),
		backfillChan:   make(chan PublishRequest, 10000),
	}
}

// --- ROUTING & SHEDDING LOGIC ---
func (p *TelemetryProxy) pushToLocalBatch(msg LocalMessage) {
	select {
	case p.localBatchChan <- msg:
	default:
		select {
		case <-p.localBatchChan:
		default:
		}
		select {
		case p.localBatchChan <- msg:
		default:
		}
	}
}

func (p *TelemetryProxy) pushToInbound(pub *paho.Publish) {
	select {
	case p.inboundChan <- pub:
	default:
		select {
		case <-p.inboundChan:
		default:
		}
		select {
		case p.inboundChan <- pub:
		default:
		}
	}
}

func (p *TelemetryProxy) pushToOutbound(req PublishRequest) {
	select {
	case p.outboundChan <- req:
	default:
		var stale PublishRequest
		select {
		case stale = <-p.outboundChan:
			select {
			case p.backfillChan <- stale:
				log.Println("Outbound queue full. Shifting oldest batch to backfill queue.")
			default:
				log.Println("Backfill queue full. Dropping oldest telemetry permanently.")
			}
		default:
		}
		select {
		case p.outboundChan <- req:
		default:
		}
	}
}

func (p *TelemetryProxy) Setup(ctx context.Context) {
	go p.batchAggregatorWorker()
	go p.mqttLoop(ctx)
	go p.bandwidthMonitorWorker(ctx)
}

// --- CORE PIPELINES ---
func (p *TelemetryProxy) mqttLoop(ctx context.Context) {
	brokerURL, err := url.Parse(fmt.Sprintf("tcp://%s:%d", p.config.MQTTBroker, p.config.MQTTPort))
	if err != nil {
		log.Fatalf("Invalid broker URL: %v", err)
	}

	cliCfg := autopaho.ClientConfig{
		BrokerUrls: []*url.URL{brokerURL},
		KeepAlive:  30,
		ClientConfig: paho.ClientConfig{
			ClientID: p.config.MQTTClientID,
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){
				func(pr paho.PublishReceived) (bool, error) {
					topic := pr.Packet.Topic

					// Deep copy payload because Paho reuses the Packet buffer.
					if topic == p.config.BridgeTopicIn {
						pubCopy := *pr.Packet
						pubCopy.Payload = make([]byte, len(pr.Packet.Payload))
						copy(pubCopy.Payload, pr.Packet.Payload)

						if pr.Packet.Properties != nil {
							propsCopy := *pr.Packet.Properties
							if len(pr.Packet.Properties.User) > 0 {
								propsCopy.User = make([]paho.UserProperty, len(pr.Packet.Properties.User))
								copy(propsCopy.User, pr.Packet.Properties.User)
							}
							pubCopy.Properties = &propsCopy
						}

						p.pushToInbound(&pubCopy)
					} else {
						payloadCopy := make([]byte, len(pr.Packet.Payload))
						copy(payloadCopy, pr.Packet.Payload)
						p.pushToLocalBatch(LocalMessage{T: topic, D: payloadCopy})
					}
					return true, nil
				},
			},
			OnClientError: func(err error) { log.Printf("MQTT Error: %v", err) },
		},
	}

	cliCfg.OnConnectionUp = func(cm *autopaho.ConnectionManager, connAck *paho.Connack) {
		log.Println("MQTT Connected. Starting Proxy pipelines.")

		var subs []paho.SubscribeOptions
		if p.config.BridgeTopicIn != "" {
			subs = append(subs, paho.SubscribeOptions{Topic: p.config.BridgeTopicIn, QoS: 0})
		}
		for _, topic := range strings.Split(p.config.LocalInterceptTopics, ",") {
			t := strings.TrimSpace(topic)
			if t != "" {
				subs = append(subs, paho.SubscribeOptions{Topic: fmt.Sprintf("$share/proxy_group/%s", t), QoS: 0})
			}
		}

		if len(subs) > 0 {
			if _, err := cm.Subscribe(context.Background(), &paho.Subscribe{Subscriptions: subs}); err != nil {
				log.Printf("Failed to subscribe: %v", err)
			} else {
				log.Println("Proxy Subscriber listening on configured topics.")
			}
		}
	}

	cm, err := autopaho.NewConnection(ctx, cliCfg)
	if err != nil {
		log.Fatalf("Fatal MQTT setup error: %v", err)
	}

	for i := 0; i < 3; i++ {
		go p.publisherWorker(cm, i)
	}
	go p.inboundProcessorWorker(cm)
	go p.backfillPublisherWorker(cm)

	<-ctx.Done()
}

func (p *TelemetryProxy) batchAggregatorWorker() {
	flushInterval := time.Duration(float64(time.Second) / p.config.TransmissionRateHz)
	for {
		time.Sleep(flushInterval)

		var batchItems []LocalMessage
		var currentSize int
		const maxBatchBytes = 128 * 1024

	drain:
		for {
			select {
			case msg := <-p.localBatchChan:
				itemSize := 2 + len(msg.T) + 4 + len(msg.D)

				if len(batchItems) > 0 && currentSize+itemSize >= maxBatchBytes {
					itemsCopy := make([]LocalMessage, len(batchItems))
					copy(itemsCopy, batchItems)
					go p.flushBatch(itemsCopy)
					batchItems = nil
					currentSize = 0
				}
				batchItems = append(batchItems, msg)
				currentSize += itemSize
			default:
				break drain
			}
		}

		if len(batchItems) > 0 {
			go p.flushBatch(batchItems)
		}
	}
}

func (p *TelemetryProxy) flushBatch(batchItems []LocalMessage) {
	var rawBuf bytes.Buffer
	for _, item := range batchItems {
		if len(item.T) > 0xFFFF {
			log.Printf("Skipping item with topic length > 65535: %d", len(item.T))
			continue
		}
		binary.Write(&rawBuf, binary.BigEndian, uint16(len(item.T)))
		rawBuf.WriteString(item.T)
		binary.Write(&rawBuf, binary.BigEndian, uint32(len(item.D)))
		rawBuf.Write(item.D)
	}

	rawPayload := rawBuf.Bytes()
	sizeIn := len(rawPayload)
	if sizeIn == 0 {
		return
	}

	tStart := time.Now()

	// Compress
	var buf bytes.Buffer
	zw, _ := zlib.NewWriterLevel(&buf, 6)
	zw.Write(rawPayload)
	zw.Close()
	compressed := buf.Bytes()

	// Encrypt
	nonce := make([]byte, chacha20poly1305.NonceSize)
	io.ReadFull(rand.Reader, nonce)
	ciphertext := p.cipher.Seal(nil, nonce, compressed, nil)
	finalPayload := append(nonce, ciphertext...)

	tElapsed := time.Since(tStart)
	if tElapsed > 50*time.Millisecond {
		log.Printf("Heavy batch compression (%d items) took %.2fms.", len(batchItems), float64(tElapsed.Microseconds())/1000.0)
	}

	sizeOut := len(finalPayload)
	p.mu.Lock()
	p.totalOutboundBytes += sizeOut
	p.totalRawBytes += sizeIn
	p.mu.Unlock()

	reduction := 0.0
	if sizeIn > 0 {
		reduction = (1.0 - float64(sizeOut)/float64(sizeIn)) * 100.0
	}
	log.Printf("compression_stats direction=outbound batch_items=%d bytes_in=%d bytes_out=%d reduction_pct=%.1f", len(batchItems), sizeIn, sizeOut, reduction)

	props := &paho.PublishProperties{
		ContentType: "application/octet-stream",
		User: []paho.UserProperty{
			{Key: "ce-specversion", Value: "1.0"},
			{Key: "ce-id", Value: generateULID()},
			{Key: "ce-type", Value: "tproxy.transport.batch"},
			{Key: "ce-source", Value: fmt.Sprintf("tproxy.%s", p.config.DaqID)},
			{Key: "txratehz", Value: fmt.Sprintf("%.1f", p.config.TransmissionRateHz)},
		},
	}

	p.pushToOutbound(PublishRequest{
		Topic:      p.config.BridgeTopicOut,
		Payload:    finalPayload,
		Properties: props,
	})
}

func (p *TelemetryProxy) inboundProcessorWorker(cm *autopaho.ConnectionManager) {
	const maxDecompressedBytes = 1024 * 1024

	for msg := range p.inboundChan {
		sizeIn := len(msg.Payload)

		p.mu.Lock()
		p.totalInboundBytes += sizeIn
		p.mu.Unlock()

		if sizeIn < chacha20poly1305.NonceSize {
			log.Println("Inbound unpack error: payload too short")
			continue
		}

		// Decrypt
		nonce := msg.Payload[:chacha20poly1305.NonceSize]
		ciphertext := msg.Payload[chacha20poly1305.NonceSize:]
		compressed, err := p.cipher.Open(nil, nonce, ciphertext, nil)
		if err != nil {
			log.Printf("Inbound decrypt error: %v", err)
			continue
		}

		// Decompress with 1 MB cap
		zr, err := zlib.NewReader(bytes.NewReader(compressed))
		if err != nil {
			log.Printf("Inbound decompress error: %v", err)
			continue
		}
		rawBytes, err := io.ReadAll(io.LimitReader(zr, maxDecompressedBytes+1))
		zr.Close()
		if err != nil {
			log.Printf("Inbound decompress read error: %v", err)
			continue
		}
		if len(rawBytes) > maxDecompressedBytes {
			log.Printf("Inbound decompress error: payload exceeded %d byte limit", maxDecompressedBytes)
			continue
		}

		sizeOut := len(rawBytes)
		reduction := 0.0
		if sizeOut > 0 {
			reduction = (1.0 - float64(sizeIn)/float64(sizeOut)) * 100.0
		}

		offset := 0
		itemCount := 0
		prefix := strings.TrimRight(p.config.UnpackTopicPrefix, "/")

		for offset < len(rawBytes) {
			if offset+2 > len(rawBytes) {
				log.Printf("Inbound frame error: truncated topic length at offset %d", offset)
				break
			}
			topicLen := int(binary.BigEndian.Uint16(rawBytes[offset : offset+2]))
			offset += 2

			if offset+topicLen > len(rawBytes) {
				log.Printf("Inbound frame error: truncated topic at offset %d", offset)
				break
			}
			topic := string(rawBytes[offset : offset+topicLen])
			offset += topicLen

			if offset+4 > len(rawBytes) {
				log.Printf("Inbound frame error: truncated payload length at offset %d", offset)
				break
			}
			payloadLen := int(binary.BigEndian.Uint32(rawBytes[offset : offset+4]))
			offset += 4

			if offset+payloadLen > len(rawBytes) {
				log.Printf("Inbound frame error: truncated payload at offset %d", offset)
				break
			}
			payload := rawBytes[offset : offset+payloadLen]
			offset += payloadLen

			targetTopic := topic
			if prefix != "" {
				targetTopic = prefix + "/" + strings.TrimLeft(topic, "/")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			cm.Publish(ctx, &paho.Publish{Topic: targetTopic, QoS: 0, Payload: payload})
			cancel()
			itemCount++
		}

		log.Printf("Routing inbound batch of %d items. reduction_pct=%.1f", itemCount, reduction)
	}
}

func (p *TelemetryProxy) bandwidthMonitorWorker(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	var lastLogTime time.Time = time.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			p.mu.Lock()

			minuteOutbound := p.totalOutboundBytes
			minuteInbound := p.totalInboundBytes
			minuteRaw := p.totalRawBytes

			p.totalOutboundBytes = 0
			p.totalInboundBytes = 0
			p.totalRawBytes = 0

			p.dailyOutboundBytes += int64(minuteOutbound)
			p.monthlyOutboundBytes += int64(minuteOutbound)

			p.dailyInboundBytes += int64(minuteInbound)
			p.monthlyInboundBytes += int64(minuteInbound)

			if now.Day() != lastLogTime.Day() {
				p.dailyOutboundBytes = int64(minuteOutbound)
				p.dailyInboundBytes = int64(minuteInbound)
			}

			if now.Month() != lastLogTime.Month() {
				p.monthlyOutboundBytes = int64(minuteOutbound)
				p.monthlyInboundBytes = int64(minuteInbound)
			}

			dailyOut := p.dailyOutboundBytes
			monthlyOut := p.monthlyOutboundBytes
			dailyIn := p.dailyInboundBytes
			monthlyIn := p.monthlyInboundBytes
			p.mu.Unlock()

			reduction := 0.0
			if minuteRaw > 0 {
				reduction = (1.0 - float64(minuteOutbound)/float64(minuteRaw)) * 100.0
			}

			minOutMB := float64(minuteOutbound) / 1024.0 / 1024.0
			dayOutMB := float64(dailyOut) / 1024.0 / 1024.0
			monthOutMB := float64(monthlyOut) / 1024.0 / 1024.0

			minInMB := float64(minuteInbound) / 1024.0 / 1024.0
			dayInMB := float64(dailyIn) / 1024.0 / 1024.0
			monthInMB := float64(monthlyIn) / 1024.0 / 1024.0

			log.Printf("bandwidth_monitor min_out_bytes=%d min_out_mb=%.4f day_out_mb=%.2f month_out_mb=%.2f reduction_pct=%.1f min_in_bytes=%d min_in_mb=%.4f day_in_mb=%.2f month_in_mb=%.2f",
				minuteOutbound, minOutMB, dayOutMB, monthOutMB, reduction, minuteInbound, minInMB, dayInMB, monthInMB)

			lastLogTime = now
		}
	}
}

func (p *TelemetryProxy) publisherWorker(cm *autopaho.ConnectionManager, workerID int) {
	for req := range p.outboundChan {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		_, err := cm.Publish(ctx, &paho.Publish{
			Topic:      req.Topic,
			QoS:        0,
			Payload:    req.Payload,
			Properties: req.Properties,
		})
		cancel()
		if err != nil {
			log.Printf("Publisher %d timeout. Shedding packet due to network backpressure: %v", workerID, err)
		}
	}
}

func (p *TelemetryProxy) backfillPublisherWorker(cm *autopaho.ConnectionManager) {
	for req := range p.backfillChan {
		for len(p.outboundChan) > 0 {
			time.Sleep(200 * time.Millisecond)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		_, err := cm.Publish(ctx, &paho.Publish{
			Topic:      req.Topic,
			QoS:        0,
			Payload:    req.Payload,
			Properties: req.Properties,
		})
		cancel()
		if err != nil {
			log.Printf("Backfill publish failed: %v", err)
		}
		time.Sleep(5 * time.Second)
	}
}

// --- UTILS & HTTP ---
func getEnv(key, defaultVal string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return defaultVal
}

func getEnvFloat(key string, defaultVal float64) float64 {
	if val, ok := os.LookupEnv(key); ok {
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return f
		}
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val, ok := os.LookupEnv(key); ok {
		if i, err := strconv.Atoi(val); err == nil {
			return i
		}
	}
	return defaultVal
}

func generateULID() string {
	t := time.Now().UTC()
	entropy := ulid.Monotonic(mathrand.New(mathrand.NewSource(t.UnixNano())), 0)
	return ulid.MustNew(ulid.Timestamp(t), entropy).String()
}

func main() {
	cfg := loadConfig()
	proxy := NewTelemetryProxy(cfg)
	proxy.Setup(context.Background())
	log.Println("Secure Telemetry Proxy initialized.")

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	http.HandleFunc("/events/inbound", func(w http.ResponseWriter, r *http.Request) {
		log.Printf("HTTP /events/inbound activity: method=%s remote=%s content_length=%d", r.Method, r.RemoteAddr, r.ContentLength)

		msg := cehttp.NewMessageFromHttpRequest(r)
		defer msg.Finish(nil)

		event, err := binding.ToEvent(context.Background(), msg)
		if err != nil {
			log.Printf("HTTP Ingest error: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		destpathIntf, err := event.Context.GetExtension("destpath")
		if err != nil || destpathIntf == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		destpath, ok := destpathIntf.(string)
		if !ok || destpath == "" {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		payloadBytes, _ := json.Marshal(event)
		proxy.pushToLocalBatch(LocalMessage{T: destpath, D: payloadBytes})
		w.WriteHeader(http.StatusNoContent)
	})

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	log.Fatal(http.ListenAndServe(addr, nil))
}