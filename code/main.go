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
				itemSize :=