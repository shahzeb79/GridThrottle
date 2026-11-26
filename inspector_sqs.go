package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type SQSInspector struct {
	Client   *sqs.Client
	QueueURL string
	Queue    string
	MaxSLA   time.Duration
}

func NewSQSInspector(region, queueNameOrURL string, maxSLA time.Duration) (*SQSInspector, error) {
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}
	client := sqs.NewFromConfig(cfg)

	queueURL := queueNameOrURL
	if !strings.HasPrefix(strings.ToLower(queueNameOrURL), "https://") {
		resolveCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		out, err := client.GetQueueUrl(resolveCtx, &sqs.GetQueueUrlInput{
			QueueName: aws.String(queueNameOrURL),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to resolve SQS queue URL for %s: %w", queueNameOrURL, err)
		}
		if out.QueueUrl == nil || *out.QueueUrl == "" {
			return nil, fmt.Errorf("AWS returned an empty SQS queue URL for %s", queueNameOrURL)
		}
		queueURL = *out.QueueUrl
	}

	return &SQSInspector{
		Client:   client,
		QueueURL: queueURL,
		Queue:    queueNameOrURL,
		MaxSLA:   maxSLA,
	}, nil
}

func (s *SQSInspector) Inspect(ctx context.Context) (QueueSLAStatus, error) {
	status := QueueSLAStatus{Broker: "sqs", QueueName: s.Queue}

	out, err := s.Client.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(s.QueueURL),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeName("ApproximateAgeOfOldestMessage"),
		},
	})
	if err != nil {
		return status, err
	}

	msgStr, ok := out.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessages)]
	if !ok {
		return status, fmt.Errorf("SQS response omitted ApproximateNumberOfMessages")
	}
	status.MessageCount, err = strconv.Atoi(msgStr)
	if err != nil || status.MessageCount < 0 {
		return status, fmt.Errorf("invalid SQS message count %q", msgStr)
	}
	if status.MessageCount == 0 {
		return status, nil
	}

	if ageStr, ok := out.Attributes["ApproximateAgeOfOldestMessage"]; ok {
		ageSec, parseErr := strconv.ParseInt(ageStr, 10, 64)
		if parseErr == nil && ageSec >= 0 {
			status.HasAgeMetric = true
			status.OldestMessageAge = time.Duration(ageSec) * time.Second
			status.SLABreachRatio = clamp(float64(status.OldestMessageAge)/float64(s.MaxSLA), 0.0, 1.0)
		}
	}

	return status, nil
}
