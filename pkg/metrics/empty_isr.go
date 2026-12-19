package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	ConsumerEmptyISRActivated   = prometheus.NewGauge(prometheus.GaugeOpts{Name: "cursus_consumer_empty_isr_activated", Help: "Whether the broker has applied the durable certified consumer empty ISR recovery activation."})
	EmptyISRAge                 = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cursus_empty_isr_age_seconds", Help: "Time since this broker observed an empty ISR."}, []string{"topic", "partition"})
	EmptyISRRequired            = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cursus_empty_isr_proofs_required", Help: "Number of current matching proofs required to recover an empty ISR."}, []string{"topic", "partition"})
	EmptyISRMatch               = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cursus_empty_isr_proofs_matching", Help: "Largest group of current matching proofs received by the Raft leader."}, []string{"topic", "partition"})
	EmptyISRLocalLag            = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cursus_empty_isr_local_offset_lag", Help: "Committed HWM minus local log end while recovering an empty ISR."}, []string{"topic", "partition"})
	EmptyISRProgress            = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cursus_empty_isr_last_progress_timestamp_seconds", Help: "Most recent successful empty ISR recovery or certified ISR readmission applied by this broker."}, []string{"topic", "partition"})
	EmptyISRProofAttempts       = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cursus_empty_isr_proof_attempts_total", Help: "Local empty ISR proof attempts by bounded outcome."}, []string{"outcome"})
	EmptyISRProofDuration       = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "cursus_empty_isr_proof_duration_seconds", Help: "Time spent constructing a local empty ISR proof.", Buckets: prometheus.ExponentialBuckets(.01, 3, 12)})
	ConsumerEmptyISRReplayCache = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cursus_consumer_empty_isr_replay_cache_total", Help: "Successfully validated consumer recovery work by partition or complete replay reuse mode."}, []string{"mode"})
)

func init() {
	prometheus.MustRegister(ConsumerEmptyISRActivated, EmptyISRAge, EmptyISRRequired, EmptyISRMatch, EmptyISRLocalLag,
		EmptyISRProgress, EmptyISRProofAttempts, EmptyISRProofDuration, ConsumerEmptyISRReplayCache)
}
