package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func testControllerConfig() ControllerConfig {
	return ControllerConfig{
		BiddingZoneEIC: "test-zone", MinReplicas: 1, MaxReplicas: 10,
		GreenCarbonLimit: 100, DirtyCarbonLimit: 500,
		CheapPriceEUR: 20, ExpensivePriceEUR: 120,
	}
}

func TestComputeTargetMaxReplicas(t *testing.T) {
	cfg := testControllerConfig()
	tests := []struct {
		name   string
		carbon float64
		price  float64
		queue  QueueSLAStatus
		want   int
	}{
		{"green and cheap", 100, 20, QueueSLAStatus{MessageCount: 1}, 10},
		{"dirty and expensive", 500, 120, QueueSLAStatus{MessageCount: 1}, 1},
		{"empty queue", 100, 20, QueueSLAStatus{MessageCount: 0}, 1},
		{"sla escape hatch", 500, 120, QueueSLAStatus{MessageCount: 1, SLABreachRatio: 1}, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ComputeTargetMaxReplicas(cfg, tt.carbon, tt.price, tt.queue); got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

func TestControllerConfigRejectsInvalidThresholds(t *testing.T) {
	cfg := testControllerConfig()
	cfg.DirtyCarbonLimit = cfg.GreenCarbonLimit
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected invalid carbon threshold error")
	}
}

func TestLoadWorkloadsRejectsInvalidReplicaRange(t *testing.T) {
	path := t.TempDir() + "/workloads.json"
	contents := `[{"namespace":"workers","keda":"worker-scaler","min_replicas":4,"max_replicas":2,"queue":"none"}]`
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadWorkloads(path); err == nil {
		t.Fatal("expected invalid replica range error")
	}
}

func TestKafkaInspectorUsesTopicLag(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/kafka/local/consumer/group-a/lag" {
			t.Errorf("unexpected lag path: %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": map[string]interface{}{
				"totallag": 900,
				"topics":   []map[string]interface{}{{"topic": "topic-a", "totallag": 12}},
			},
		})
	}))
	defer server.Close()
	inspector := KafkaLagInspector{
		AdminAPIURL: server.URL, Client: server.Client(), Topic: "topic-a",
		ConsumerGroup: "group-a", MaxLagHint: 100,
	}
	status, err := inspector.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.MessageCount != 12 {
		t.Fatalf("got topic lag %d, want 12", status.MessageCount)
	}
	if status.SLABreachRatio != 0.12 {
		t.Fatalf("got SLA ratio %g, want 0.12", status.SLABreachRatio)
	}
}

func TestKafkaInspectorErrorsWhenConfiguredTopicIsMissing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":{"totallag":10,"topics":[]}}`))
	}))
	defer server.Close()
	inspector := KafkaLagInspector{AdminAPIURL: server.URL, Client: server.Client(), Topic: "missing", ConsumerGroup: "group-a"}
	if _, err := inspector.Inspect(context.Background()); err == nil {
		t.Fatal("expected missing topic error")
	}
}

func TestKafkaInspectorSumsBurrowPartitionLagForTopic(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":{"totallag":900,"partitions":[{"topic":"topic-a","lag":4},{"topic":"topic-a","lag":6},{"topic":"topic-b","lag":90}]}}`))
	}))
	defer server.Close()
	inspector := KafkaLagInspector{AdminAPIURL: server.URL, Client: server.Client(), Topic: "topic-a", ConsumerGroup: "group-a"}
	status, err := inspector.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.MessageCount != 10 {
		t.Fatalf("got topic lag %d, want 10", status.MessageCount)
	}
}

func TestPatchKedaMaxReplicasDeadbandStepAndUrgent(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "keda.sh", Version: "v1alpha1", Resource: "scaledobjects"}
	scheme := runtime.NewScheme()
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject",
		"metadata": map[string]interface{}{"name": "worker", "namespace": "workers", "resourceVersion": "1"},
		"spec":     map[string]interface{}{"maxReplicaCount": int64(5)},
	}}
	client := dynamicfake.NewSimpleDynamicClient(scheme, obj)
	ctx := context.Background()

	got, err := PatchKedaMaxReplicas(ctx, client, "workers", "worker", 6, false)
	if err != nil {
		t.Fatal(err)
	}
	if got != 5 {
		t.Fatalf("deadband applied %d, want 5", got)
	}

	got, err = PatchKedaMaxReplicas(ctx, client, "workers", "worker", 10, false)
	if err != nil {
		t.Fatal(err)
	}
	if got != 7 {
		t.Fatalf("ordinary step applied %d, want 7", got)
	}

	got, err = PatchKedaMaxReplicas(ctx, client, "workers", "worker", 10, true)
	if err != nil {
		t.Fatal(err)
	}
	if got != 10 {
		t.Fatalf("urgent update applied %d, want 10", got)
	}

	updated, err := client.Resource(gvr).Namespace("workers").Get(ctx, "worker", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	value, found, err := unstructured.NestedInt64(updated.Object, "spec", "maxReplicaCount")
	if err != nil || !found {
		t.Fatalf("read patched field: found=%v err=%v", found, err)
	}
	if value != 10 {
		t.Fatalf("stored maxReplicaCount=%d, want 10", value)
	}
}

func TestMetricsReadinessAndPrometheusOutput(t *testing.T) {
	metrics := NewControllerMetrics()
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("not-ready status=%d", response.Code)
	}
	metrics.SetReady(true)
	metrics.SetGrid(42, 180, time.Now(), true)
	metrics.SetWorkload("workers", "scaler", QueueSLAStatus{Broker: "sqs", QueueName: "jobs", MessageCount: 3, SLABreachRatio: 0.4}, 5)
	metrics.Inc("queue_inspection")
	response = httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{"carbon_controller_ready 1", "carbon_controller_grid_price_eur_per_mwh 42", "carbon_controller_queue_messages", `operation="queue_inspection"`} {
		if !strings.Contains(response.Body.String(), expected) {
			t.Errorf("metrics output missing %q", expected)
		}
	}
}

func TestEntsoeGETRetriesTransientStatus(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests == 1 {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()
	client := NewEntsoeClient("unused")
	client.HTTPClient = server.Client()
	body, err := client.doGET(context.Background(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "ok" || requests != 2 {
		t.Fatalf("body=%q requests=%d, want body=ok and 2 requests", body, requests)
	}
}
