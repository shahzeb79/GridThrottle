package main

import (
	"compress/gzip"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	coordinationv1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// ============================================================================
// 1. ENTSO-E XML Schema & IPCC Emission Factors
// ============================================================================

type PublicationMarketDocument struct {
	TimeSeries []struct {
		CurveType  string `xml:"curveType"` // A01 (fixed) or A03 (variable/sparse block)
		AuctionPos int    `xml:"classificationSequence_AttributeInstanceComponent.position"`
		Period     struct {
			TimeInterval struct {
				Start string `xml:"start"`
				End   string `xml:"end"`
			} `xml:"timeInterval"`
			Resolution string `xml:"resolution"` // PT15M or PT60M
			Points     []struct {
				Position int     `xml:"position"`
				Price    float64 `xml:"price.amount"`
			} `xml:"Point"`
		} `xml:"Period"`
	} `xml:"TimeSeries"`
}

type GLMarketDocument struct {
	TimeSeries []struct {
		InDomain  string `xml:"inBiddingZone_Domain.mRID"`
		OutDomain string `xml:"outBiddingZone_Domain.mRID"`
		MktPSR    struct {
			PSRType string `xml:"psrType"`
		} `xml:"MktPSRType"`
		Period struct {
			TimeInterval struct {
				Start string `xml:"start"`
				End   string `xml:"end"`
			} `xml:"timeInterval"`
			Resolution string `xml:"resolution"`
			Points     []struct {
				Position int     `xml:"position"`
				Quantity float64 `xml:"quantity"`
			} `xml:"Point"`
		} `xml:"Period"`
	} `xml:"TimeSeries"`
}

var ipccEmissionFactors = map[string]float64{
	"B01": 230.0,  // Biomass
	"B02": 1050.0, // Fossil Brown coal / Lignite
	"B03": 900.0,  // Fossil Coal-derived gas
	"B04": 490.0,  // Fossil Gas
	"B05": 820.0,  // Fossil Hard coal
	"B06": 780.0,  // Fossil Oil
	"B09": 38.0,   // Geothermal
	"B10": 24.0,   // Hydro Pumped Storage
	"B11": 24.0,   // Hydro Run-of-river
	"B12": 24.0,   // Hydro Water Reservoir
	"B14": 12.0,   // Nuclear
	"B15": 100.0,  // Other renewable
	"B16": 45.0,   // Solar
	"B17": 600.0,  // Waste
	"B18": 12.0,   // Wind Offshore
	"B19": 11.0,   // Wind Onshore
	"B20": 700.0,  // Other fossil
}

// ============================================================================
// 2. Day-Ahead Price Cache (0ms Local Lookups)
// ============================================================================

type PriceSlot struct {
	Start time.Time
	End   time.Time
	Price float64
}

type PriceCache struct {
	mu    sync.RWMutex
	slots []PriceSlot
}

// Lookup returns the active spot price for timestamp t, plus how much future runway remains in cache
func (pc *PriceCache) Lookup(t time.Time) (price float64, futureRunway time.Duration, ok bool) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if len(pc.slots) == 0 {
		return 0, 0, false
	}

	lastEnd := pc.slots[len(pc.slots)-1].End
	if lastEnd.After(t) {
		futureRunway = lastEnd.Sub(t)
	}

	for _, s := range pc.slots {
		if !t.Before(s.Start) && t.Before(s.End) {
			return s.Price, futureRunway, true
		}
	}
	return 0, futureRunway, false
}

func (pc *PriceCache) Replace(newSlots []PriceSlot) {
	sort.Slice(newSlots, func(i, j int) bool {
		return newSlots[i].Start.Before(newSlots[j].Start)
	})
	pc.mu.Lock()
	pc.slots = newSlots
	pc.mu.Unlock()
}

// ============================================================================
// 3. ENTSO-E Client with Gzip, IPv4 & Sparse-Curve Expansion
// ============================================================================

type EntsoeClient struct {
	Token      string
	HTTPClient *http.Client
	PriceCache *PriceCache
}

func NewEntsoeClient(token string) *EntsoeClient {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp4", addr)
		},
		ForceAttemptHTTP2:     false,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 55 * time.Second,
	}

	return &EntsoeClient{
		Token:      token,
		PriceCache: &PriceCache{},
		HTTPClient: &http.Client{
			Transport: transport,
			Timeout:   65 * time.Second,
		},
	}
}

func formatEntsoeTime(t time.Time) string {
	return t.UTC().Format("200601021504")
}

func entsoeResolutionDuration(resolution string) (time.Duration, bool) {
	switch resolution {
	case "PT15M":
		return 15 * time.Minute, true
	case "PT30M":
		return 30 * time.Minute, true
	case "PT60M", "PT1H":
		return time.Hour, true
	default:
		return 0, false
	}
}

func (c *EntsoeClient) doGET(ctx context.Context, url string) ([]byte, error) {
	delay := 300 * time.Millisecond
	for attempt := 0; attempt < 3; attempt++ {
		body, retry, err := c.doGETOnce(ctx, url)
		if err == nil || !retry || attempt == 2 {
			return body, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		delay *= 2
	}
	return nil, fmt.Errorf("ENTSO-E request exhausted retries")
}

func (c *EntsoeClient) doGETOnce(ctx context.Context, url string) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; GridController/1.0)")
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, ctx.Err() == nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		retry := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError
		return nil, retry, fmt.Errorf("ENTSO-E returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var reader io.ReadCloser = resp.Body
	if resp.Header.Get("Content-Encoding") == "gzip" {
		gzReader, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, false, fmt.Errorf("gzip reader error: %w", err)
		}
		defer gzReader.Close()
		reader = gzReader
	}

	const maxResponseBytes = 32 << 20
	body, err := io.ReadAll(io.LimitReader(reader, maxResponseBytes+1))
	if err != nil {
		return nil, false, err
	}
	if len(body) > maxResponseBytes {
		return nil, false, fmt.Errorf("ENTSO-E response exceeds %d bytes", maxResponseBytes)
	}
	return body, false, nil
}

// GetSpotPrice checks the local 24h cache first and only hits ENTSO-E when future runway < 6h
func (c *EntsoeClient) GetSpotPrice(ctx context.Context, eic string) (float64, bool, error) {
	now := time.Now().UTC()

	// Refresh cache if less than 6 hours of future day-ahead prices remain
	if price, runway, ok := c.PriceCache.Lookup(now); ok && runway >= 6*time.Hour {
		return price, true, nil
	}

	// Fetch [now - 1h, now + 36h] to capture today + tomorrow's published auction
	start := now.Add(-1 * time.Hour)
	end := now.Add(36 * time.Hour)

	query := url.Values{}
	query.Set("securityToken", c.Token)
	query.Set("documentType", "A44")
	query.Set("contract_MarketAgreement.type", "A01")
	query.Set("in_Domain", eic)
	query.Set("out_Domain", eic)
	query.Set("periodStart", formatEntsoeTime(start))
	query.Set("periodEnd", formatEntsoeTime(end))
	endpoint := "https://web-api.tp.entsoe.eu/api?" + query.Encode()

	body, err := c.doGET(ctx, endpoint)
	if err != nil {
		// If network fails, fall back to any remaining valid slot in cache
		if price, _, ok := c.PriceCache.Lookup(now); ok {
			return price, true, nil
		}
		return 0, false, err
	}

	var doc PublicationMarketDocument
	if err := xml.Unmarshal(body, &doc); err != nil {
		return 0, false, fmt.Errorf("xml parse error: %w", err)
	}

	slotMap := make(map[int64]PriceSlot)

	for _, ts := range doc.TimeSeries {
		// In DE-LU and AT, position=1 is main SDAC auction; position=2 is EXAA (skip)
		if ts.AuctionPos != 0 && ts.AuctionPos != 1 {
			continue
		}
		if len(ts.Period.Points) == 0 {
			continue
		}

		pStart, err := time.Parse(time.RFC3339, ts.Period.TimeInterval.Start)
		if err != nil {
			continue
		}
		pEnd, err := time.Parse(time.RFC3339, ts.Period.TimeInterval.End)
		if err != nil {
			continue
		}

		step, supportedResolution := entsoeResolutionDuration(ts.Period.Resolution)
		if !supportedResolution {
			continue
		}

		totalSlots := int(pEnd.Sub(pStart) / step)
		pts := ts.Period.Points
		sort.Slice(pts, func(i, j int) bool { return pts[i].Position < pts[j].Position })

		// Expand sparse A03 run-length encoded blocks into explicit time slots
		ptIdx := 0
		currentPrice := pts[0].Price
		for pos := 1; pos <= totalSlots; pos++ {
			if ptIdx < len(pts) && pts[ptIdx].Position == pos {
				currentPrice = pts[ptIdx].Price
				ptIdx++
			}
			sTime := pStart.Add(time.Duration(pos-1) * step)
			slotMap[sTime.Unix()] = PriceSlot{
				Start: sTime,
				End:   sTime.Add(step),
				Price: currentPrice,
			}
		}
	}

	if len(slotMap) == 0 {
		return 0, false, fmt.Errorf("no valid SDAC price slots parsed for EIC %s", eic)
	}

	slots := make([]PriceSlot, 0, len(slotMap))
	for _, s := range slotMap {
		slots = append(slots, s)
	}
	c.PriceCache.Replace(slots)

	price, _, ok := c.PriceCache.Lookup(now)
	if !ok {
		return 0, false, fmt.Errorf("current timestamp %v not covered in refreshed price cache", now)
	}
	return price, false, nil
}

// FetchCarbonIntensity queries A75 and computes live gCO2/kWh from the generation mix
func (c *EntsoeClient) FetchCarbonIntensity(ctx context.Context, eic string) (float64, time.Time, error) {
	now := time.Now().UTC()
	start := now.Add(-90 * time.Minute)
	end := now

	query := url.Values{}
	query.Set("securityToken", c.Token)
	query.Set("documentType", "A75")
	query.Set("processType", "A16")
	query.Set("in_Domain", eic)
	query.Set("periodStart", formatEntsoeTime(start))
	query.Set("periodEnd", formatEntsoeTime(end))
	endpoint := "https://web-api.tp.entsoe.eu/api?" + query.Encode()

	body, err := c.doGET(ctx, endpoint)
	if err != nil {
		return 0, time.Time{}, err
	}

	var doc GLMarketDocument
	if err := xml.Unmarshal(body, &doc); err != nil {
		return 0, time.Time{}, fmt.Errorf("xml parse error: %w", err)
	}

	var totalMW, totalGramsCO2 float64
	oldestSample := time.Time{}

	for _, ts := range doc.TimeSeries {
		if ts.InDomain == "" || len(ts.Period.Points) == 0 || ts.Period.TimeInterval.Start == "" {
			continue
		}

		latestPoint := ts.Period.Points[0]
		for _, point := range ts.Period.Points[1:] {
			if point.Position > latestPoint.Position {
				latestPoint = point
			}
		}
		latestMW := latestPoint.Quantity
		periodStart, parseErr := time.Parse(time.RFC3339, ts.Period.TimeInterval.Start)
		if parseErr != nil {
			continue
		}
		step, supportedResolution := entsoeResolutionDuration(ts.Period.Resolution)
		if !supportedResolution {
			continue
		}
		sampleTime := periodStart.Add(time.Duration(maxInt(latestPoint.Position-1, 0)) * step)
		if oldestSample.IsZero() || sampleTime.Before(oldestSample) {
			oldestSample = sampleTime
		}
		factor, exists := ipccEmissionFactors[ts.MktPSR.PSRType]
		if !exists {
			factor = 400.0
		}

		totalMW += latestMW
		totalGramsCO2 += latestMW * factor
	}

	if totalMW == 0 {
		return 0, time.Time{}, fmt.Errorf("zero total generation returned for EIC %s", eic)
	}

	if oldestSample.IsZero() {
		return 0, time.Time{}, fmt.Errorf("generation mix has no valid sample timestamp for EIC %s", eic)
	}
	return totalGramsCO2 / totalMW, oldestSample, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ============================================================================
// 4. Backpressure Decision Engine & Multi-Workload Reconciliation Loop
// ============================================================================

type ControllerConfig struct {
	BiddingZoneEIC    string
	MinReplicas       int
	MaxReplicas       int
	GreenCarbonLimit  float64
	DirtyCarbonLimit  float64
	CheapPriceEUR     float64
	ExpensivePriceEUR float64
}

func (cfg ControllerConfig) Validate() error {
	if cfg.BiddingZoneEIC == "" {
		return fmt.Errorf("bidding zone EIC is required")
	}
	if cfg.MinReplicas <= 0 || cfg.MaxReplicas < cfg.MinReplicas {
		return fmt.Errorf("invalid replica bounds %d..%d", cfg.MinReplicas, cfg.MaxReplicas)
	}
	if cfg.DirtyCarbonLimit <= cfg.GreenCarbonLimit {
		return fmt.Errorf("dirty carbon limit must be greater than green carbon limit")
	}
	if cfg.ExpensivePriceEUR <= cfg.CheapPriceEUR {
		return fmt.Errorf("expensive price must be greater than cheap price")
	}
	for name, value := range map[string]float64{
		"green carbon limit": cfg.GreenCarbonLimit,
		"dirty carbon limit": cfg.DirtyCarbonLimit,
		"cheap price":        cfg.CheapPriceEUR,
		"expensive price":    cfg.ExpensivePriceEUR,
	} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return fmt.Errorf("%s must be finite", name)
		}
	}
	return nil
}

func ComputeTargetMaxReplicas(
	cfg ControllerConfig,
	carbonIntensity float64,
	spotPrice float64,
	sla QueueSLAStatus,
) int {
	if cfg.Validate() != nil {
		return cfg.MinReplicas
	}
	if math.IsNaN(carbonIntensity) || math.IsInf(carbonIntensity, 0) || carbonIntensity < 0 || math.IsNaN(spotPrice) || math.IsInf(spotPrice, 0) {
		return cfg.MinReplicas
	}
	// 1. If queue is empty, hold at MinReplicas without unnecessary scale-up
	if sla.MessageCount == 0 {
		return cfg.MinReplicas
	}

	// 2. Grid greenness scores: 1.0 = green/cheap (full speed), 0.0 = dirty/expensive (full throttle)
	carbonScore := 1.0 - ((carbonIntensity - cfg.GreenCarbonLimit) / (cfg.DirtyCarbonLimit - cfg.GreenCarbonLimit))
	carbonScore = clamp(carbonScore, 0.0, 1.0)

	priceScore := 1.0 - ((spotPrice - cfg.CheapPriceEUR) / (cfg.ExpensivePriceEUR - cfg.CheapPriceEUR))
	priceScore = clamp(priceScore, 0.0, 1.0)

	throttleFactor := (0.6 * priceScore) + (0.4 * carbonScore)

	// 3. SLA Escape Hatch: once oldest job exceeds 50% of its SLA wait limit,
	// smoothly override backpressure toward 1.0 (MaxReplicas) so deadlines aren't missed.
	if sla.SLABreachRatio > 0.5 {
		urgency := (sla.SLABreachRatio - 0.5) * 2.0 // Maps [0.5..1.0] -> [0.0..1.0]
		throttleFactor = throttleFactor + (1.0-throttleFactor)*urgency
		log.Printf("[SLA-BOOST] [%s] Oldest job at %.0f%% of SLA (%v old) -> boosting speed factor to %.2f",
			sla.QueueName, sla.SLABreachRatio*100, sla.OldestMessageAge.Round(time.Second), throttleFactor)
	}

	span := float64(cfg.MaxReplicas - cfg.MinReplicas)
	return cfg.MinReplicas + int(throttleFactor*span+0.5)
}

func clamp(val, min, max float64) float64 {
	if val < min {
		return min
	}
	if val > max {
		return max
	}
	return val
}

func main() {
	token := "dd8a8743-bf65-4ac2-a44f-a391646e27b5"
	if token == "" {
		log.Fatal("ENTSOE_API_TOKEN environment variable is required")
	}

	configPath := os.Getenv("WORKLOADS_CONFIG")
	if configPath == "" {
		configPath = "workloads.json"
	}
	workloads, err := LoadWorkloads(configPath)
	if err != nil {
		log.Fatalf("Startup workload config error: %v", err)
	}
	log.Printf("[CONFIG] Loaded %d carbon-aware workload targets from %s", len(workloads), configPath)

	kubeConfig, err := NewKubeRESTConfig()
	if err != nil {
		log.Fatalf("Failed to load Kubernetes config: %v", err)
	}
	clientset, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		log.Fatalf("Failed to initialize Kubernetes clientset: %v", err)
	}
	dynClient, err := dynamic.NewForConfig(kubeConfig)
	if err != nil {
		log.Fatalf("Failed to initialize Kubernetes dynamic client: %v", err)
	}
	leaseClient, err := coordinationv1.NewForConfig(kubeConfig)
	if err != nil {
		log.Fatalf("Failed to initialize Kubernetes lease client: %v", err)
	}

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 15*time.Second)
	eicCode, err := DetectClusterEIC(startupCtx, clientset)
	cancelStartup()
	if err != nil {
		log.Fatalf("Startup topology detection failed: %v", err)
	}

	cfg := ControllerConfig{
		BiddingZoneEIC:    eicCode,
		MinReplicas:       1,
		MaxReplicas:       10,
		GreenCarbonLimit:  envFloat("GREEN_CARBON_LIMIT", 150.0),
		DirtyCarbonLimit:  envFloat("DIRTY_CARBON_LIMIT", 450.0),
		CheapPriceEUR:     envFloat("CHEAP_PRICE_EUR", 40.0),
		ExpensivePriceEUR: envFloat("EXPENSIVE_PRICE_EUR", 130.0),
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid controller config: %v", err)
	}

	client := NewEntsoeClient(token)
	metrics := NewControllerMetrics()
	metricsAddress := os.Getenv("METRICS_ADDR")
	if metricsAddress == "" {
		metricsAddress = ":8080"
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	rootCtx, cancelRoot := context.WithCancel(signalCtx)
	defer cancelRoot()
	server := &http.Server{Addr: metricsAddress, Handler: metrics.Handler(), ReadHeaderTimeout: 5 * time.Second}
	serverErrCh := make(chan error, 1)
	go func() {
		log.Printf("[HTTP] Health and metrics listening on %s", metricsAddress)
		if serveErr := server.ListenAndServe(); serveErr != nil && serveErr != http.ErrServerClosed {
			serverErrCh <- serveErr
		}
	}()
	go func() {
		select {
		case serveErr := <-serverErrCh:
			log.Printf("[ERROR] Health/metrics server stopped: %v", serveErr)
			cancelRoot()
		case <-rootCtx.Done():
		}
	}()
	leaseNamespace := os.Getenv("POD_NAMESPACE")
	if leaseNamespace == "" {
		leaseNamespace = "kube-system"
	}
	identity := os.Getenv("POD_NAME")
	if identity == "" {
		hostname, _ := os.Hostname()
		identity = hostname
	}
	identity += "_" + string(uuid.NewUUID())
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: "carbon-backpressure-controller", Namespace: leaseNamespace},
		Client:     leaseClient,
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
	}
	log.Printf("[LEADER] Participating in lease %s/%s as %s", leaseNamespace, lock.LeaseMeta.Name, identity)
	leaderelection.RunOrDie(rootCtx, leaderelection.LeaderElectionConfig{
		Lock:            lock,
		LeaseDuration:   30 * time.Second,
		RenewDeadline:   20 * time.Second,
		RetryPeriod:     5 * time.Second,
		ReleaseOnCancel: true,
		Name:            "carbon-backpressure-controller",
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leaderCtx context.Context) {
				log.Printf("[LEADER] Leadership acquired")
				metrics.SetReady(true)
				runController(leaderCtx, workloads, cfg, client, dynClient, metrics)
			},
			OnStoppedLeading: func() {
				metrics.SetReady(false)
				log.Printf("[LEADER] Leadership stopped")
			},
			OnNewLeader: func(newLeader string) { log.Printf("[LEADER] Current leader: %s", newLeader) },
		},
	})
	metrics.SetReady(false)
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("[WARN] HTTP server shutdown: %v", err)
	}
}

func envFloat(name string, fallback float64) float64 {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		log.Fatalf("Invalid %s: %v", name, err)
	}
	return parsed
}

func runController(ctx context.Context, workloads []WorkloadTarget, cfg ControllerConfig, client *EntsoeClient, dynClient dynamic.Interface, metrics *ControllerMetrics) {
	const maxCarbonSampleAge = 30 * time.Minute
	var lastCarbon float64
	var lastCarbonSample time.Time
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	reconcile := func() {
		startWall := time.Now()
		var wg sync.WaitGroup
		var price float64
		var fromCache bool
		var priceErr error
		var carbon float64
		var carbonSample time.Time
		var carbonErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			fetchCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			price, fromCache, priceErr = client.GetSpotPrice(fetchCtx, cfg.BiddingZoneEIC)
		}()
		go func() {
			defer wg.Done()
			fetchCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			carbon, carbonSample, carbonErr = client.FetchCarbonIntensity(fetchCtx, cfg.BiddingZoneEIC)
		}()
		wg.Wait()
		if ctx.Err() != nil {
			return
		}
		if priceErr != nil {
			metrics.Inc("spot_price_fetch")
			log.Printf("[WARN] Spot price fetch failed; retaining current KEDA limits for this cycle: %v", priceErr)
			return
		}
		now := time.Now().UTC()
		carbonFresh := carbonErr == nil && !carbonSample.IsZero() && !carbonSample.After(now.Add(5*time.Minute)) && now.Sub(carbonSample) <= maxCarbonSampleAge
		if carbonFresh {
			lastCarbon, lastCarbonSample = carbon, carbonSample
		} else {
			if carbonErr == nil {
				carbonErr = fmt.Errorf("generation mix sample timestamp %s is outside the freshness window", carbonSample.Format(time.RFC3339))
			}
			metrics.Inc("carbon_intensity_fetch_or_stale")
			if !lastCarbonSample.IsZero() && now.Sub(lastCarbonSample) <= maxCarbonSampleAge {
				carbon, carbonSample = lastCarbon, lastCarbonSample
				carbonFresh = true
				log.Printf("[WARN] Generation mix unavailable (%v); using last sample from %s", carbonErr, carbonSample.Format(time.RFC3339))
			} else {
				carbon = (cfg.GreenCarbonLimit + cfg.DirtyCarbonLimit) / 2
				carbonFresh = false
				log.Printf("[WARN] Generation mix unavailable (%v); using neutral carbon midpoint", carbonErr)
			}
		}
		metrics.SetGrid(price, carbon, carbonSample, carbonFresh)
		cacheTag := "API"
		if fromCache {
			cacheTag = "CACHE"
		}
		log.Printf("[GRID] Zone=%s | Price=%.2f EUR/MWh [%s] | Carbon=%.1f gCO2/kWh | CarbonSample=%s",
			cfg.BiddingZoneEIC, price, cacheTag, carbon, carbonSample.Format(time.RFC3339))

		var workloadWG sync.WaitGroup
		for _, target := range workloads {
			workloadWG.Add(1)
			go func(w WorkloadTarget) {
				defer workloadWG.Done()
				inspectCtx, cancelInspect := context.WithTimeout(ctx, 10*time.Second)
				slaStatus, inspectErr := w.inspector.Inspect(inspectCtx)
				cancelInspect()
				if inspectErr != nil {
					metrics.Inc("queue_inspection")
					log.Printf("[WARN] [%s/%s] Queue inspect failed; applying grid-only throttle: %v", w.Namespace, w.ScaledObj, inspectErr)
					slaStatus = QueueSLAStatus{Broker: w.QueueType, QueueName: w.QueueName, MessageCount: 1}
				}
				if slaStatus.MessageCount < 0 {
					slaStatus.MessageCount = 0
				}
				slaStatus.SLABreachRatio = clamp(slaStatus.SLABreachRatio, 0, 1)
				wlCfg := cfg
				wlCfg.MinReplicas, wlCfg.MaxReplicas = w.MinReplicas, w.MaxReplicas
				targetMax := ComputeTargetMaxReplicas(wlCfg, carbon, price, slaStatus)
				urgent := slaStatus.SLABreachRatio >= 0.9
				patchCtx, cancelPatch := context.WithTimeout(ctx, 10*time.Second)
				appliedMax, patchErr := PatchKedaMaxReplicas(patchCtx, dynClient, w.Namespace, w.ScaledObj, targetMax, urgent)
				cancelPatch()
				if patchErr != nil {
					metrics.Inc("keda_patch")
					log.Printf("[ERROR] [%s/%s] Failed to patch KEDA: %v", w.Namespace, w.ScaledObj, patchErr)
					return
				}
				metrics.SetWorkload(w.Namespace, w.ScaledObj, slaStatus, appliedMax)
				log.Printf("[WORKLOAD] %s/%s (%s:%s) | Queue=%d (SLA=%.0f%%) -> desired=%d applied=%d",
					w.Namespace, w.ScaledObj, w.QueueType, w.QueueName, slaStatus.MessageCount, slaStatus.SLABreachRatio*100, targetMax, appliedMax)
			}(target)
		}
		workloadWG.Wait()
		metrics.SetReconcileDuration(time.Since(startWall))
		metrics.SetReady(true)
		log.Printf("[RECONCILE] Completed %d workloads in %v", len(workloads), time.Since(startWall).Round(time.Millisecond))
	}
	reconcile()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reconcile()
		}
	}
}
