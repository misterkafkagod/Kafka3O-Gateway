package httpapi

import (
	"bytes"
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/metrics"
)

type prometheusHandler struct {
	getMetrics       metrics.GetMetrics
	partitionMetrics bool
}

// NewPrometheusHandler serves only GET /metrics in the Prometheus text format; it never reaches the Kafka API routes.
// partitionMetrics adds the per-partition offsets and lag.
func NewPrometheusHandler(getMetrics metrics.GetMetrics, partitionMetrics bool) http.Handler {
	return prometheusHandler{getMetrics: getMetrics, partitionMetrics: partitionMetrics}
}

func (h prometheusHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var body bytes.Buffer
	clusterMetrics := h.getMetrics.Execute(r.Context())
	err := metrics.WritePrometheusText(&body, clusterMetrics)
	if err == nil && h.partitionMetrics {
		err = metrics.WritePartitionPrometheusText(&body, clusterMetrics)
	}
	if err != nil {
		http.Error(w, "could not write metrics", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write(body.Bytes())
}
