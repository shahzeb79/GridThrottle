package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

var scaledObjectGVR = schema.GroupVersionResource{
	Group:    "keda.sh",
	Version:  "v1alpha1",
	Resource: "scaledobjects",
}

// NewKubeDynamicClient initializes a dynamic Kubernetes client for patching KEDA CRDs
func NewKubeDynamicClient() (dynamic.Interface, error) {
	config, err := NewKubeRESTConfig()
	if err != nil {
		return nil, err
	}
	return dynamic.NewForConfig(config)
}

// PatchKedaMaxReplicas updates spec.maxReplicaCount, steps ordinary changes by
// at most two replicas, and applies urgent SLA boosts immediately.
func PatchKedaMaxReplicas(ctx context.Context, dynClient dynamic.Interface, namespace, name string, desired int, urgent bool) (int, error) {
	if desired <= 0 {
		return 0, fmt.Errorf("maxReplicaCount must be positive")
	}
	resource := dynClient.Resource(scaledObjectGVR).Namespace(namespace)
	backoff := 200 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		obj, err := resource.Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			current, found, nestedErr := unstructured.NestedInt64(obj.Object, "spec", "maxReplicaCount")
			if nestedErr != nil {
				return 0, fmt.Errorf("read current maxReplicaCount: %w", nestedErr)
			}
			effective := desired
			if found && !urgent {
				delta := int64(desired) - current
				if delta > -2 && delta < 2 {
					effective = int(current) // one-replica deadband prevents oscillation
				} else if delta > 2 {
					effective = int(current + 2)
				} else if delta < -2 {
					effective = int(current - 2)
				}
			}
			if found && int64(effective) == current {
				return effective, nil
			}
			patchPayload := map[string]interface{}{
				"metadata": map[string]interface{}{"resourceVersion": obj.GetResourceVersion()},
				"spec":     map[string]interface{}{"maxReplicaCount": effective},
			}
			patchBytes, marshalErr := json.Marshal(patchPayload)
			if marshalErr != nil {
				return 0, marshalErr
			}
			_, err = resource.Patch(ctx, name, types.MergePatchType, patchBytes, metav1.PatchOptions{})
			if err == nil {
				return effective, nil
			}
		}
		lastErr = err
		if !retryableKubernetesError(err) || attempt == 4 {
			break
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-timer.C:
		}
		backoff *= 2
	}
	return 0, lastErr
}

func retryableKubernetesError(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsConflict(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) {
		return true
	}
	var networkErr net.Error
	return errors.As(err, &networkErr)
}
