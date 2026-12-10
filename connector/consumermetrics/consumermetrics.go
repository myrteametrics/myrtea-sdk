// Package consumermetrics holds the Prometheus metrics shared by the Kafka consumers of the SDK (the franz-go one in
// connector/kafka and the deprecated sarama one in connector). They answer the questions a message counter cannot:
//   - is a partition stuck on a message? (in-flight since, per partition)
//   - how long does one message take to process? (the real throughput limit of a pod)
//   - when did the consumer last turn and last finish a message?
//
// A flat message counter means either "quiet topic" or "stuck consumer"; the in-flight gauge tells them apart.
// The metrics live on the default registry, so every connector linking the SDK exposes them on /metrics.
package consumermetrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	lastPoll = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "myrtea",
		Name:      "kafka_connector_last_poll_timestamp_seconds",
		Help:      "Unix time of the last turn of any consumer loop of the process. It does not detect a single stuck partition (the other loops keep it moving), and with franz-go it also stops on a quiet topic: use message_in_flight_since_timestamp_seconds to detect a stuck consumer.",
	})

	lastMessage = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "myrtea",
		Name:      "kafka_connector_last_message_timestamp_seconds",
		Help:      "Unix time at which the last message of the topic finished processing (processed, filtered or rejected alike).",
	}, []string{"topic"})

	duration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "myrtea",
		Name:      "kafka_connector_message_duration_seconds",
		Help:      "Time to process one Kafka message, by topic, in seconds (a recovered panic is counted by the franz-go consumer, not by the sarama one).",
		Buckets:   []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, []string{"topic"})

	inFlightSince = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "myrtea",
		Name:      "kafka_connector_message_in_flight_since_timestamp_seconds",
		Help:      "Unix time at which the message currently being processed on the partition was started, 0 when the partition is idle. A partition is stuck when the value is above 0 and old.",
	}, []string{"topic", "partition"})

	// now is replaceable in tests.
	now = time.Now
)

// Poll records that the consumer loop just turned.
func Poll() {
	lastPoll.Set(unix(now()))
}

// Claim exposes a newly assigned partition as idle.
func Claim(topic string, partition int32) {
	inFlight(topic, partition).Set(0)
}

// Start records that the processing of a message of the partition begins.
func Start(topic string, partition int32) {
	inFlight(topic, partition).Set(unix(now()))
}

// Release removes the series of a partition that this consumer no longer owns.
func Release(topic string, partition int32) {
	inFlightSince.DeleteLabelValues(topic, label(partition))
}

// Processed records one message of the partition that took `elapsed` and has just finished.
func Processed(topic string, partition int32, elapsed time.Duration) {
	inFlight(topic, partition).Set(0)
	duration.WithLabelValues(topic).Observe(elapsed.Seconds())
	lastMessage.WithLabelValues(topic).Set(unix(now()))
}

func inFlight(topic string, partition int32) prometheus.Gauge {
	return inFlightSince.WithLabelValues(topic, label(partition))
}

func label(partition int32) string { return strconv.FormatInt(int64(partition), 10) }

func unix(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

// HeartbeatInterval is how often an idle sarama claim loop calls Poll.
const HeartbeatInterval = 15 * time.Second
