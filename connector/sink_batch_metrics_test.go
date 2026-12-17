package connector

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// value reads a counter without extra test dependencies.
func value(c prometheus.Counter) float64 {
	m := &dto.Metric{}
	if err := c.Write(m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue()
}

func newTestSink(url string) *BatchSink {
	client := retryablehttp.NewClient()
	client.RetryMax = 0
	client.Logger = nil
	return NewBatchSink(url, client, 10, time.Second, nil, false)
}

func TestSendToIngesterCountsOutcomes(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(int(status.Load())) }))
	defer srv.Close()
	sink := newTestSink(srv.URL)
	bir := &BulkIngestRequest{DocumentType: "t"}
	send := func() error { return sink.SendToIngester(context.Background(), bir) }

	count := func(status, reason string) float64 { return value(metricSinkBatches.WithLabelValues(status, reason)) }
	ok0, failed0, httpStatus0 := count("ok", ""), count("error", "request_failed"), count("error", "http_status")

	if err := send(); err != nil {
		t.Fatalf("200 must succeed: %v", err)
	}
	status.Store(http.StatusBadRequest) // not retried by the client: reaches the status check
	if err := send(); err == nil {
		t.Fatal("400 must fail")
	}
	status.Store(http.StatusTooManyRequests) // retried, then the client gives up
	if err := send(); err == nil {
		t.Fatal("429 must fail")
	}
	srv.Close()
	if err := send(); err == nil {
		t.Fatal("a closed server must fail")
	}

	if got := count("ok", "") - ok0; got != 1 {
		t.Errorf("ok: got %v, want 1", got)
	}
	if got := count("error", "http_status") - httpStatus0; got != 1 {
		t.Errorf("http_status: got %v, want 1", got)
	}
	if got := count("error", "request_failed") - failed0; got != 2 {
		t.Errorf("request_failed: got %v, want 2 (429 after retries, and a closed server)", got)
	}
}

func TestFlushBufferCountsDroppedBatches(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTooManyRequests) }))
	defer srv.Close()
	sink := newTestSink(srv.URL)
	sink.FormatToBIRs = func([]Message) []*BulkIngestRequest {
		return []*BulkIngestRequest{{DocumentType: "a"}, nil, {DocumentType: "b"}, {DocumentType: "c"}}
	}
	before := value(metricSinkDroppedBatches)
	sink.flushBuffer(context.Background(), []Message{nil})
	if got := value(metricSinkDroppedBatches) - before; got != 3 {
		t.Fatalf("dropped batches: got %v, want 3 (the failed one and the two after it)", got)
	}
}

func TestSendToIngesterCountsCanceled(t *testing.T) {
	sink := newTestSink("http://127.0.0.1:0")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled := metricSinkBatches.WithLabelValues("error", "canceled")
	before := value(canceled)
	if err := sink.SendToIngester(ctx, &BulkIngestRequest{DocumentType: "t"}); err == nil {
		t.Fatal("a canceled context must fail")
	}
	if got := value(canceled) - before; got != 1 {
		t.Fatalf("canceled: got %v, want 1", got)
	}
}

func TestSendToIngesterDoesNotHangOnStalledBody(t *testing.T) {
	previous := drainTimeout
	drainTimeout = 100 * time.Millisecond
	defer func() { drainTimeout = previous }()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() // headers are sent, the body never ends
		<-release
	}))
	defer srv.Close()
	defer close(release)

	sink := newTestSink(srv.URL)
	sink.Client.HTTPClient.Timeout = 0 // the case where nothing else would interrupt the read
	done := make(chan error, 1)
	go func() { done <- sink.SendToIngester(context.Background(), &BulkIngestRequest{DocumentType: "t"}) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the batch was accepted (200), got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SendToIngester is blocked on the response body")
	}
}

func TestSendToIngesterReusesTheConnection(t *testing.T) {
	var connections atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	sink := newTestSink(srv.URL)
	sink.Client = retryablehttp.NewClient()
	sink.Client.Logger = nil
	for range 3 {
		if err := sink.SendToIngester(context.Background(), &BulkIngestRequest{DocumentType: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("connections: got %d, want 1", got)
	}
}
