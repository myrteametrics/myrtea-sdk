package connector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.uber.org/zap"
)

// Sink metrics (registered once on the default registry, so every connector that links the SDK exposes them).
// Until they existed, a failed send to the ingester was neither logged nor counted: the connector kept reading
// Kafka and advancing its offsets, so its lag stayed low while no data reached the ingester.
var (
	metricSinkBatches = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "myrtea",
		Name:      "sink_batches_sent_total",
		Help:      "Attempts to send a batch to the ingester, by status (ok, error) and, on error, its reason (request_failed, http_status, marshal, canceled). request_failed = the client gave up: network error, or a 429 / 5xx still failing after its retries. canceled = interrupted by the shutdown of the connector.",
	}, []string{"status", "reason"})

	metricSinkFlushDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "myrtea",
		Name:      "sink_flush_duration_seconds",
		Help:      "Time to send one batch to the ingester (including the client's retries), in seconds.",
		Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	})

	metricSinkDroppedBatches = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "myrtea",
		Name:      "sink_dropped_batches_total",
		Help:      "Batches lost by a failed flush: the one that failed and those after it, which are not sent.",
	})
)

// Limits of the response body drain done to reuse the connection. Beyond them the connection is simply closed.
const maxDrainBytes = 4096

// drainTimeout is a variable so that tests can shorten it.
var drainTimeout = 2 * time.Second

// sendError carries the reason of a failed send so that it can be counted and logged.
type sendError struct {
	reason     string
	statusCode int
	err        error
}

func (e *sendError) Error() string { return e.err.Error() }
func (e *sendError) Unwrap() error { return e.err }

type FormatToBIRs func([]Message) []*BulkIngestRequest

// BatchSink ..
type BatchSink struct {
	TargetURL    string
	Send         chan Message
	Client       *retryablehttp.Client
	BufferSize   int
	FlushTimeout time.Duration
	FormatToBIRs FormatToBIRs // TODO: Change to be more generic ? (sending []byte or interface{})
	DryRun       bool
}

// NewBatchSink constructor for BatchSink
func NewBatchSink(targetURL string, client *retryablehttp.Client, bufferSize int, flushTimeout time.Duration,
	formatToBIRs FormatToBIRs, dryRun bool) *BatchSink {
	return &BatchSink{
		TargetURL:    targetURL,
		Client:       client,
		Send:         make(chan Message, 100),
		BufferSize:   bufferSize,
		FlushTimeout: flushTimeout,
		FormatToBIRs: formatToBIRs,
		DryRun:       dryRun,
	}
}

func (sink *BatchSink) Start(ctx context.Context) {
	buffer := make([]Message, 0)
	forceFlush := sink.resetForceFlush(sink.FlushTimeout)

mainLoop:
	for {
		select {
		case <-forceFlush:
			if l := len(buffer); l > 0 {
				zap.L().Info("flushing buffer after flush timeout", zap.Int("buffer", l))
				sink.flushBuffer(ctx, buffer)
				buffer = buffer[:0]
			}
			forceFlush = sink.resetForceFlush(sink.FlushTimeout)

		case pm, ok := <-sink.Send:
			if !ok {
				// Channel was closed
				zap.L().Info("Sink send channel was closed")
				break mainLoop
			}
			buffer = append(buffer, pm)
			if len(buffer) >= sink.BufferSize {
				zap.L().Info("flushing buffer after max length reached", zap.Int("buffer_length", sink.BufferSize))
				sink.flushBuffer(ctx, buffer)
				buffer = buffer[:0]
				forceFlush = sink.resetForceFlush(sink.FlushTimeout)
			}
		}
	}

	if len(buffer) > 0 {
		zap.L().Info("flushing buffer after stopping sink", zap.Int("buffer_length", sink.BufferSize))
		sink.flushBuffer(ctx, buffer)
	}
}

// Stop closes sink data channel
func (sink *BatchSink) Stop() {
	close(sink.Send)
}

func (sink *BatchSink) AddMessageToQueue(message Message) {
	sink.Send <- message
}

func (sink *BatchSink) SendToIngester(ctx context.Context, bir *BulkIngestRequest) error {
	start := time.Now()
	err := sink.sendToIngester(ctx, bir)
	metricSinkFlushDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		reason := "request_failed"
		var se *sendError
		if errors.As(err, &se) {
			reason = se.reason
		}
		metricSinkBatches.WithLabelValues("error", reason).Inc()
		return err
	}
	metricSinkBatches.WithLabelValues("ok", "").Inc()
	return nil
}

func (sink *BatchSink) sendToIngester(ctx context.Context, bir *BulkIngestRequest) error {
	json, err := jsoni.Marshal(bir)
	if err != nil {
		zap.L().Error("cannot marshall bulkIngestRequest", zap.Error(err))
		return &sendError{reason: "marshal", err: err}
	}

	// reqCtx lets the drain below give up on a body that never ends, even with a client that has no timeout.
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := retryablehttp.NewRequestWithContext(reqCtx, "POST", sink.TargetURL, bytes.NewBuffer(json))
	if err != nil {
		return &sendError{reason: "request_failed", err: err}
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := sink.Client.Do(req)
	if err != nil {
		reason := "request_failed"
		if errors.Is(ctx.Err(), context.Canceled) {
			reason = "canceled"
		}
		return &sendError{reason: reason, err: err}
	}
	// Drain then close the body, so that the connection can be reused. The drain is bounded in size and in time:
	// flushes are synchronous, a server stalling its body would otherwise stop the sink.
	defer func() {
		timer := time.AfterFunc(drainTimeout, cancel)
		defer timer.Stop()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		// Reached for statuses the retrying client does not retry (e.g. 400, 404); 429 / 5xx surface as request_failed.
		return &sendError{reason: "http_status", statusCode: resp.StatusCode, err: errors.New("status code != 200")}
	}
	return nil
}

func (sink *BatchSink) resetForceFlush(d time.Duration) <-chan time.Time {
	return time.After(d)
}

func (sink *BatchSink) flushBuffer(ctx context.Context, buffer []Message) {
	if len(buffer) == 0 {
		return
	}

	birs := sink.FormatToBIRs(buffer)
	if len(birs) == 0 {
		return
	}

	if !sink.DryRun {
		for i, bir := range birs {
			if bir == nil {
				zap.L().Warn("Couldn't create the BIR with the given data")
				continue
			}
			err := sink.SendToIngester(ctx, bir)
			if err != nil {
				// Behaviour unchanged (the rest of the flush is abandoned) but no longer silent.
				dropped := 0
				for _, lost := range birs[i:] {
					if lost != nil {
						dropped++
					}
				}
				fields := []zap.Field{zap.Error(err), zap.Int("droppedBatches", dropped), zap.String("targetURL", sink.TargetURL)}
				var se *sendError
				if errors.As(err, &se) && se.statusCode != 0 {
					fields = append(fields, zap.Int("statusCode", se.statusCode))
				}
				zap.L().Error("sink: sending a batch to the ingester failed, this batch and the rest of the flush are dropped", fields...)
				metricSinkDroppedBatches.Add(float64(dropped))
				return
			}
		}
	} else {
		for _, bir := range birs {
			zap.L().Debug("SendToIngester", zap.Any("bir", bir))
		}
	}
}
