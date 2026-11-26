package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// QueueSLAStatus is the normalized backlog and urgency telemetry returned by any broker
type QueueSLAStatus struct {
	Broker           string
	QueueName        string
	MessageCount     int
	OldestMessageAge time.Duration
	SLABreachRatio   float64 // 0.0 (fresh/empty) -> 1.0 (at or past maxSLA)
	HasAgeMetric     bool
}

// QueueInspector abstracts queue depth and SLA urgency across message brokers
type QueueInspector interface {
	Inspect(ctx context.Context) (QueueSLAStatus, error)
}

// InspectorConfig holds broker connection settings (parsed from ScaledObject annotations or env vars)
type InspectorConfig struct {
	Broker        string        // "rabbitmq", "kafka", "sqs", "none"
	QueueName     string        // Queue name (RabbitMQ/SQS) or Topic name (Kafka)
	MaxSLA        time.Duration // Maximum allowed queue wait time before full scale-up
	Endpoint      string        // RabbitMQ management URL or Kafka bootstrap/admin URL
	Vhost         string        // RabbitMQ vhost (defaults to "/")
	ConsumerGroup string        // Kafka consumer group ID
	Username      string
	Password      string
	AWSRegion     string
	MaxLagHint    int // For brokers without native message age (e.g., Kafka lag threshold)
}

// NewQueueInspector instantiates the matching QueueInspector for a workload's broker type
func NewQueueInspector(cfg InspectorConfig) (QueueInspector, error) {
	if cfg.MaxSLA <= 0 {
		cfg.MaxSLA = 30 * time.Minute
	}

	switch strings.ToLower(strings.TrimSpace(cfg.Broker)) {
	case "rabbitmq":
		if cfg.Endpoint == "" || cfg.QueueName == "" {
			return nil, fmt.Errorf("rabbitmq endpoint and queue name are required")
		}
		parsed, err := url.Parse(cfg.Endpoint)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return nil, fmt.Errorf("invalid rabbitmq endpoint %q", cfg.Endpoint)
		}
		if cfg.Vhost == "" {
			cfg.Vhost = "/"
		}
		return &RabbitMQInspector{
			Client:        &http.Client{Timeout: 10 * time.Second},
			ManagementURL: cfg.Endpoint,
			Vhost:         cfg.Vhost,
			QueueName:     cfg.QueueName,
			Username:      cfg.Username,
			Password:      cfg.Password,
			MaxSLA:        cfg.MaxSLA,
		}, nil

	case "sqs":
		if cfg.AWSRegion == "" || cfg.QueueName == "" {
			return nil, fmt.Errorf("sqs aws_region and queue name are required")
		}
		return NewSQSInspector(cfg.AWSRegion, cfg.QueueName, cfg.MaxSLA)

	case "kafka":
		if cfg.Endpoint == "" || cfg.QueueName == "" || cfg.ConsumerGroup == "" {
			return nil, fmt.Errorf("kafka endpoint, topic, and consumer_group are required")
		}
		parsed, err := url.Parse(cfg.Endpoint)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return nil, fmt.Errorf("invalid kafka lag endpoint %q", cfg.Endpoint)
		}
		return &KafkaLagInspector{
			Client:        &http.Client{Timeout: 10 * time.Second},
			AdminAPIURL:   cfg.Endpoint, // e.g., Kafka Exporter / Burrow / Strimzi metrics endpoint
			Topic:         cfg.QueueName,
			ConsumerGroup: cfg.ConsumerGroup,
			MaxLagHint:    cfg.MaxLagHint,
		}, nil

	case "", "none":
		// Pure grid-driven scaling without queue SLA inspection
		return &NoopInspector{}, nil

	default:
		return nil, fmt.Errorf("unsupported queue broker %q", cfg.Broker)
	}
}

// NoopInspector assumes backlog exists so scaling is governed purely by carbon & spot price
type NoopInspector struct{}

func (n *NoopInspector) Inspect(ctx context.Context) (QueueSLAStatus, error) {
	return QueueSLAStatus{Broker: "none", MessageCount: 1, SLABreachRatio: 0.0}, nil
}
