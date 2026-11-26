package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// WorkloadTarget binds a message broker queue/topic to a specific KEDA ScaledObject
type WorkloadTarget struct {
	// KEDA ScaledObject target
	Namespace   string `json:"namespace"`
	ScaledObj   string `json:"keda"`
	MinReplicas int    `json:"min_replicas"`
	MaxReplicas int    `json:"max_replicas"`

	// Broker & SLA settings
	QueueType     string `json:"queue"`          // "rabbitmq", "kafka", "sqs", "none"
	QueueName     string `json:"queue_name"`     // Queue name or Kafka topic
	SLADeadline   string `json:"sla_deadline"`   // e.g., "30m", "2h"
	Endpoint      string `json:"endpoint"`       // RabbitMQ Mgmt URL or Kafka lag API URL
	Vhost         string `json:"vhost"`          // RabbitMQ vhost (default "/")
	ConsumerGroup string `json:"consumer_group"` // Kafka consumer group
	Username      string `json:"username"`
	Password      string `json:"password"`
	AWSRegion     string `json:"aws_region"`
	MaxLagHint    int    `json:"max_lag_hint"`

	// Runtime inspector instantiated once at startup
	inspector QueueInspector
	slaDur    time.Duration
}

// LoadWorkloads reads the JSON workload list and initializes a QueueInspector per entry
func LoadWorkloads(path string) ([]WorkloadTarget, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read workload config %s: %w", path, err)
	}

	var targets []WorkloadTarget
	if err := json.Unmarshal(raw, &targets); err != nil {
		return nil, fmt.Errorf("failed to parse workload JSON: %w", err)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("workload config %s contains 0 targets", path)
	}

	seen := make(map[string]struct{}, len(targets))
	for i := range targets {
		t := &targets[i]
		if t.Namespace == "" {
			t.Namespace = "default"
		}
		if t.MinReplicas == 0 {
			t.MinReplicas = 1
		} else if t.MinReplicas < 0 {
			return nil, fmt.Errorf("min_replicas must be positive for %s/%s", t.Namespace, t.ScaledObj)
		}
		if t.MaxReplicas == 0 {
			t.MaxReplicas = 10
		}
		if t.MaxReplicas < t.MinReplicas {
			return nil, fmt.Errorf("max_replicas (%d) is below min_replicas (%d) for %s/%s", t.MaxReplicas, t.MinReplicas, t.Namespace, t.ScaledObj)
		}
		if t.ScaledObj == "" {
			return nil, fmt.Errorf("keda ScaledObject name is required for workload in namespace %q", t.Namespace)
		}
		key := t.Namespace + "/" + t.ScaledObj
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("duplicate KEDA target %s", key)
		}
		seen[key] = struct{}{}

		t.slaDur = 30 * time.Minute
		if t.SLADeadline != "" {
			d, err := time.ParseDuration(t.SLADeadline)
			if err != nil {
				return nil, fmt.Errorf("invalid sla_deadline %q for %s/%s: %w", t.SLADeadline, t.Namespace, t.ScaledObj, err)
			}
			t.slaDur = d
		}
		if t.slaDur <= 0 {
			return nil, fmt.Errorf("sla_deadline must be positive for %s/%s", t.Namespace, t.ScaledObj)
		}
		t.QueueType = strings.ToLower(strings.TrimSpace(t.QueueType))
		if t.QueueType == "" {
			t.QueueType = "none"
		}
		if t.QueueType != "none" && t.QueueName == "" {
			return nil, fmt.Errorf("queue_name is required for %s workload %s/%s", t.QueueType, t.Namespace, t.ScaledObj)
		}

		insp, err := NewQueueInspector(InspectorConfig{
			Broker:        t.QueueType,
			QueueName:     t.QueueName,
			MaxSLA:        t.slaDur,
			Endpoint:      t.Endpoint,
			Vhost:         t.Vhost,
			ConsumerGroup: t.ConsumerGroup,
			Username:      t.Username,
			Password:      t.Password,
			AWSRegion:     t.AWSRegion,
			MaxLagHint:    t.MaxLagHint,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to init inspector for %s/%s: %w", t.Namespace, t.ScaledObj, err)
		}
		t.inspector = insp
	}

	return targets, nil
}
