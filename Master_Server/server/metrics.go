package server

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

// Lightweight Prometheus text metrics (no external deps).
var (
	metricDeleteAttempts   atomic.Int64
	metricDeleteSuccess    atomic.Int64
	metricRepairSuccess    atomic.Int64
	metricOrphanEnqueued   atomic.Int64
)

func (ms *MasterServer) metricsHandler(w http.ResponseWriter, r *http.Request) {
	role := "0"
	if ms.IsPrimary() {
		role = "1"
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintf(w, "# HELP shardfs_master_primary 1 if this node holds primary.\n")
	_, _ = fmt.Fprintf(w, "# TYPE shardfs_master_primary gauge\n")
	_, _ = fmt.Fprintf(w, "shardfs_master_primary %s\n", role)
	_, _ = fmt.Fprintf(w, "# HELP shardfs_chunk_delete_attempts_total Delete RPCs attempted.\n")
	_, _ = fmt.Fprintf(w, "# TYPE shardfs_chunk_delete_attempts_total counter\n")
	_, _ = fmt.Fprintf(w, "shardfs_chunk_delete_attempts_total %d\n", metricDeleteAttempts.Load())
	_, _ = fmt.Fprintf(w, "# HELP shardfs_chunk_delete_success_total Successful chunk deletes.\n")
	_, _ = fmt.Fprintf(w, "# TYPE shardfs_chunk_delete_success_total counter\n")
	_, _ = fmt.Fprintf(w, "shardfs_chunk_delete_success_total %d\n", metricDeleteSuccess.Load())
	_, _ = fmt.Fprintf(w, "# HELP shardfs_repair_success_total Successful repair replications.\n")
	_, _ = fmt.Fprintf(w, "# TYPE shardfs_repair_success_total counter\n")
	_, _ = fmt.Fprintf(w, "shardfs_repair_success_total %d\n", metricRepairSuccess.Load())
	_, _ = fmt.Fprintf(w, "# HELP shardfs_orphan_delete_enqueued_total Orphan deletes enqueued.\n")
	_, _ = fmt.Fprintf(w, "# TYPE shardfs_orphan_delete_enqueued_total counter\n")
	_, _ = fmt.Fprintf(w, "shardfs_orphan_delete_enqueued_total %d\n", metricOrphanEnqueued.Load())
}
