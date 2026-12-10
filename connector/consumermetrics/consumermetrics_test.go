package consumermetrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func read(t *testing.T, m prometheus.Metric) *dto.Metric {
	t.Helper()
	out := &dto.Metric{}
	if err := m.Write(out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestPollAndProcessed(t *testing.T) {
	at := time.Unix(1_700_000_000, 0)
	now = func() time.Time { return at }
	defer func() { now = time.Now }()

	Poll()
	if got := read(t, lastPoll).GetGauge().GetValue(); got != 1_700_000_000 {
		t.Fatalf("last poll: got %v", got)
	}

	// Histograms live for the whole process: compare with the state before, so that -count=N works.
	before := read(t, duration.WithLabelValues("topic-a").(prometheus.Metric)).GetHistogram()
	Processed("topic-a", 0, 40*time.Millisecond)
	Processed("topic-a", 0, 2*time.Second)
	if got := read(t, lastMessage.WithLabelValues("topic-a")).GetGauge().GetValue(); got != 1_700_000_000 {
		t.Fatalf("last message: got %v", got)
	}
	h := read(t, duration.WithLabelValues("topic-a").(prometheus.Metric)).GetHistogram()
	if got := h.GetSampleCount() - before.GetSampleCount(); got != 2 {
		t.Fatalf("observations: got %d, want 2", got)
	}
	if sum := h.GetSampleSum() - before.GetSampleSum(); sum < 2.03 || sum > 2.05 {
		t.Fatalf("sum: got %v, want ~2.04", sum)
	}

	// A topic that was never read has no last-message series value yet.
	if got := read(t, lastMessage.WithLabelValues("quiet-topic")).GetGauge().GetValue(); got != 0 {
		t.Fatalf("untouched topic: got %v, want 0", got)
	}
}

func TestInFlightPerPartition(t *testing.T) {
	at := time.Unix(1_700_000_000, 0)
	now = func() time.Time { return at }
	defer func() { now = time.Now }()
	since := func(partition string) float64 {
		return read(t, inFlightSince.WithLabelValues("topic-b", partition)).GetGauge().GetValue()
	}

	Claim("topic-b", 0)
	Claim("topic-b", 1)
	Start("topic-b", 0)
	// Another partition keeps working: it must not hide the stuck one.
	Start("topic-b", 1)
	Processed("topic-b", 1, time.Millisecond)

	if got := since("0"); got != 1_700_000_000 {
		t.Fatalf("stuck partition: got %v", got)
	}
	if got := since("1"); got != 0 {
		t.Fatalf("idle partition: got %v, want 0", got)
	}

	Release("topic-b", 0)
	Release("topic-b", 1)
	if inFlightSince.DeleteLabelValues("topic-b", "0") {
		t.Fatal("the series of a released partition must be gone")
	}
}
