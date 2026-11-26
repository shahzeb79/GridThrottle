package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// European cloud regions mapped to ENTSO-E Bidding Zone EICs (Area Y codes)
var cloudRegionToEIC = map[string]string{
	// AWS Europe
	"aws:eu-central-1": "10Y1001A1001A82H", // Frankfurt -> Germany/Luxembourg (DE-LU)
	"aws:eu-central-2": "10YCH-SWISSGRIDZ", // Zurich -> Switzerland (CH)
	"aws:eu-west-1":    "10Y1001A1001A59C", // Dublin -> Ireland SEM (IE-SEM)
	"aws:eu-west-2":    "10Y1001A1001A92E", // London -> Great Britain (GB)
	"aws:eu-west-3":    "10YFR-RTE------C", // Paris -> France (FR)
	"aws:eu-north-1":   "10Y1001A1001A46L", // Stockholm -> Sweden Zone 3 (SE3)
	"aws:eu-south-1":   "10Y1001A1001A73I", // Milan -> Italy North (IT-NORD)
	"aws:eu-south-2":   "10YES-REE------0", // Aragon -> Spain (ES)

	// GCP Europe
	"gcp:europe-west1":      "10YBE----------2", // St. Ghislain -> Belgium (BE)
	"gcp:europe-west3":      "10Y1001A1001A82H", // Frankfurt -> Germany/Luxembourg (DE-LU)
	"gcp:europe-west4":      "10YNL----------L", // Eemshaven -> Netherlands (NL)
	"gcp:europe-west6":      "10YCH-SWISSGRIDZ", // Zurich -> Switzerland (CH)
	"gcp:europe-west8":      "10Y1001A1001A73I", // Milan -> Italy North (IT-NORD)
	"gcp:europe-west9":      "10YFR-RTE------C", // Paris -> France (FR)
	"gcp:europe-north1":     "10YFI-1--------U", // Hamina -> Finland (FI)
	"gcp:europe-central2":   "10YPL-AREA-----S", // Warsaw -> Poland (PL)
	"gcp:europe-southwest1": "10YES-REE------0", // Madrid -> Spain (ES)

	// Azure Europe
	"azure:germanywestcentral": "10Y1001A1001A82H", // Frankfurt -> Germany/Luxembourg (DE-LU)
	"azure:westeurope":         "10YNL----------L", // Middenmeer -> Netherlands (NL)
	"azure:northeurope":        "10Y1001A1001A59C", // Dublin -> Ireland SEM (IE-SEM)
	"azure:francecentral":      "10YFR-RTE------C", // Paris -> France (FR)
	"azure:swedencentral":      "10Y1001A1001A46L", // Gävle -> Sweden Zone 3 (SE3)
	"azure:norwayeast":         "10YNO-1--------2", // Oslo -> Norway Zone 1 (NO1)
	"azure:switzerlandnorth":   "10YCH-SWISSGRIDZ", // Zurich -> Switzerland (CH)
	"azure:italynorth":         "10Y1001A1001A73I", // Milan -> Italy North (IT-NORD)
	"azure:polandcentral":      "10YPL-AREA-----S", // Warsaw -> Poland (PL)
	"azure:spaincentral":       "10YES-REE------0", // Madrid -> Spain (ES)
}

// NewKubeRESTConfig loads in-cluster credentials or falls back to kubeconfig.
func NewKubeRESTConfig() (*rest.Config, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			home, _ := os.UserHomeDir()
			kubeconfig = filepath.Join(home, ".kube", "config")
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("failed to load kubeconfig: %w", err)
		}
	}
	return config, nil
}

// NewKubeClientset builds a typed Kubernetes client.
func NewKubeClientset() (*kubernetes.Clientset, error) {
	config, err := NewKubeRESTConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(config)
}

func detectCloudProvider(providerID string) string {
	switch {
	case strings.HasPrefix(providerID, "aws://"):
		return "aws"
	case strings.HasPrefix(providerID, "gce://"):
		return "gcp"
	case strings.HasPrefix(providerID, "azure://"):
		return "azure"
	default:
		return "custom"
	}
}

// DetectClusterEIC inspects Kubernetes Nodes to resolve the cluster's ENTSO-E EIC code
func DetectClusterEIC(ctx context.Context, clientset *kubernetes.Clientset) (string, error) {
	// 1. Allow explicit env var override for local Kind/Minikube testing
	if override := os.Getenv("ENTSOE_EIC_OVERRIDE"); override != "" {
		log.Printf("[TOPOLOGY] Using explicit ENTSOE_EIC_OVERRIDE=%s", override)
		return override, nil
	}

	// 2. List all nodes in the cluster
	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to list kubernetes nodes: %w", err)
	}
	if len(nodes.Items) == 0 {
		return "", fmt.Errorf("cluster returned 0 nodes")
	}

	// Prefer Ready, schedulable workers and sort by name so discovery is stable.
	readyWorkers := make([]int, 0, len(nodes.Items))
	readyNodes := make([]int, 0, len(nodes.Items))
	for i := range nodes.Items {
		n := &nodes.Items[i]
		ready := false
		for _, condition := range n.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				ready = true
				break
			}
		}
		if !ready {
			continue
		}
		readyNodes = append(readyNodes, i)
		_, controlPlane := n.Labels["node-role.kubernetes.io/control-plane"]
		_, oldMaster := n.Labels["node-role.kubernetes.io/master"]
		if !n.Spec.Unschedulable && !controlPlane && !oldMaster {
			readyWorkers = append(readyWorkers, i)
		}
	}
	selected := readyWorkers
	if len(selected) == 0 {
		selected = readyNodes
	}
	if len(selected) == 0 {
		return "", fmt.Errorf("cluster has no Ready nodes for grid topology detection")
	}
	sort.Slice(selected, func(i, j int) bool { return nodes.Items[selected[i]].Name < nodes.Items[selected[j]].Name })

	// A custom EIC label takes precedence, but conflicting node labels are unsafe.
	customCodes := make(map[string]string)
	for _, i := range selected {
		n := nodes.Items[i]
		if code := n.Labels["grid.io/entsoe-eic"]; code != "" {
			customCodes[code] = n.Name
		}
	}
	if len(customCodes) > 1 {
		return "", fmt.Errorf("selected nodes have conflicting grid.io/entsoe-eic labels")
	}
	if len(customCodes) == 1 {
		for code, node := range customCodes {
			log.Printf("[TOPOLOGY] Node=%s supplies explicit ENTSO-E EIC=%s", node, code)
			return code, nil
		}
	}

	resolved := make(map[string]string)
	for _, i := range selected {
		n := nodes.Items[i]
		region := n.Labels["topology.kubernetes.io/region"]
		if region == "" {
			continue
		}
		provider := detectCloudProvider(n.Spec.ProviderID)
		lookupKey := fmt.Sprintf("%s:%s", provider, strings.ToLower(strings.ReplaceAll(region, " ", "")))
		eic, exists := cloudRegionToEIC[lookupKey]
		if !exists {
			return "", fmt.Errorf("no ENTSO-E EIC mapping found for %s on node %s", lookupKey, n.Name)
		}
		resolved[eic] = n.Name
	}
	if len(resolved) == 0 {
		return "", fmt.Errorf("Ready nodes are missing topology.kubernetes.io/region (set ENTSOE_EIC_OVERRIDE for local clusters)")
	}
	if len(resolved) > 1 {
		return "", fmt.Errorf("cluster nodes resolve to multiple ENTSO-E bidding zones; configure ENTSOE_EIC_OVERRIDE or a uniform node label")
	}
	for eic, node := range resolved {
		log.Printf("[TOPOLOGY] Auto-detected Node=%s -> EIC=%s", node, eic)
		return eic, nil
	}
	return "", fmt.Errorf("unable to resolve cluster ENTSO-E bidding zone")
}
