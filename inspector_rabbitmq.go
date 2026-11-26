package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type RabbitMQInspector struct {
	Client        *http.Client
	ManagementURL string
	Vhost         string
	QueueName     string
	Username      string
	Password      string
	MaxSLA        time.Duration
}

type rabbitQueuePayload struct {
	Messages             int    `json:"messages"`
	HeadMessageTimestamp *int64 `json:"head_message_timestamp"` // Unix epoch in seconds
}

func (r *RabbitMQInspector) Inspect(ctx context.Context) (QueueSLAStatus, error) {
	status := QueueSLAStatus{Broker: "rabbitmq", QueueName: r.QueueName}

	u, err := url.Parse(r.ManagementURL)
	if err != nil {
		return status, fmt.Errorf("invalid rabbitmq URL: %w", err)
	}
	u.Path = fmt.Sprintf("/api/queues/%s/%s", r.Vhost, r.QueueName)
	u.RawPath = fmt.Sprintf("/api/queues/%s/%s", url.PathEscape(r.Vhost), url.PathEscape(r.QueueName))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return status, err
	}
	req.SetBasicAuth(r.Username, r.Password)

	resp, err := r.Client.Do(req)
	if err != nil {
		return status, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return status, fmt.Errorf("rabbitmq management API returned HTTP %d", resp.StatusCode)
	}

	var payload rabbitQueuePayload
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&payload); err != nil {
		return status, err
	}

	status.MessageCount = payload.Messages
	if payload.Messages == 0 {
		return status, nil
	}

	if payload.HeadMessageTimestamp != nil && *payload.HeadMessageTimestamp > 0 {
		status.HasAgeMetric = true
		ts := *payload.HeadMessageTimestamp
		var headTime time.Time
		if ts > 1e11 {
			headTime = time.UnixMilli(ts)
		} else {
			headTime = time.Unix(ts, 0)
		}

		age := time.Since(headTime)
		if age < 0 {
			age = 0
		}
		status.OldestMessageAge = age
		status.SLABreachRatio = clamp(float64(age)/float64(r.MaxSLA), 0.0, 1.0)
	}

	return status, nil
}
