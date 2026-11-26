package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// KafkaLagInspector queries a Kafka lag endpoint (e.g., LinkedIn Burrow or custom lag sidecar)
type KafkaLagInspector struct {
	AdminAPIURL   string // e.g., "http://burrow.kafka.svc.cluster.local:8000"
	Client        *http.Client
	Topic         string
	ConsumerGroup string
	MaxLagHint    int // Lag count at which SLA urgency reaches 1.0 (e.g., 5000 msgs)
}

type burrowLagResponse struct {
	Status struct {
		TotalLag int `json:"totallag"`
		Topics   []struct {
			Topic    string `json:"topic"`
			TotalLag int    `json:"totallag"`
		} `json:"topics"`
		Partitions []struct {
			Topic string `json:"topic"`
			Lag   int    `json:"lag"`
		} `json:"partitions"`
	} `json:"status"`
}

func (k *KafkaLagInspector) Inspect(ctx context.Context) (QueueSLAStatus, error) {
	status := QueueSLAStatus{Broker: "kafka", QueueName: k.Topic, HasAgeMetric: false}

	endpoint := strings.TrimRight(k.AdminAPIURL, "/") + "/v3/kafka/local/consumer/" + url.PathEscape(k.ConsumerGroup) + "/lag"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return status, err
	}

	client := k.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return status, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return status, fmt.Errorf("kafka lag API returned HTTP %d", resp.StatusCode)
	}

	var payload burrowLagResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&payload); err != nil {
		return status, err
	}

	status.MessageCount = payload.Status.TotalLag
	if k.Topic != "" {
		found := false
		for _, topic := range payload.Status.Topics {
			if topic.Topic == k.Topic {
				status.MessageCount = topic.TotalLag
				found = true
				break
			}
		}
		if !found {
			partitionLag := 0
			for _, partition := range payload.Status.Partitions {
				if partition.Topic == k.Topic {
					partitionLag += partition.Lag
					found = true
				}
			}
			if found {
				status.MessageCount = partitionLag
			}
		}
		if !found {
			return status, fmt.Errorf("kafka lag response has no entry for topic %q in consumer group %q", k.Topic, k.ConsumerGroup)
		}
	}
	if status.MessageCount == 0 {
		return status, nil
	}

	maxLag := k.MaxLagHint
	if maxLag <= 0 {
		maxLag = 5000
	}
	status.SLABreachRatio = clamp(float64(status.MessageCount)/float64(maxLag), 0.0, 1.0)
	return status, nil
}
