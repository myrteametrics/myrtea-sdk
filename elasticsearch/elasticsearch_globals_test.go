package elasticsearch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
)

// silentServer accepts the connections but never answers, like a frozen node or a proxy without backend.
// The returned channel receives a value for each request received.
func silentServer(t *testing.T) (*httptest.Server, <-chan struct{}) {
	received := make(chan struct{}, 16)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case received <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})
	return server, received
}

func restoreGlobals(t *testing.T) {
	_globalMu.RLock()
	prevC, prevConfig := _globalC, _globalConfig
	_globalMu.RUnlock()
	prevTimeout := versionCheckTimeout
	t.Cleanup(func() {
		_globalMu.Lock()
		_globalC, _globalConfig = prevC, prevConfig
		_globalMu.Unlock()
		versionCheckTimeout = prevTimeout
	})
}

func TestReplaceGlobalsSilentServer(t *testing.T) {
	restoreGlobals(t)
	versionCheckTimeout = 200 * time.Millisecond
	server, received := silentServer(t)

	done := make(chan error, 1)
	go func() {
		done <- ReplaceGlobals(elasticsearch.Config{Addresses: []string{server.URL}, MaxRetries: 0})
	}()

	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("the version check was not sent")
	}

	// the version check is running: the client must be readable meanwhile
	clientRead := make(chan *elasticsearch.TypedClient, 1)
	go func() { clientRead <- C() }()
	select {
	case client := <-clientRead:
		if client == nil {
			t.Error("the new client must be set before the version check")
		}
	case <-time.After(time.Second):
		t.Fatal("C() must not be blocked by the version check")
	}

	// the version check gives up after its timeout, and the client is replaced anyway
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("a failed version check must not fail ReplaceGlobals: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ReplaceGlobals must not block on a server which never answers")
	}
}

func TestCheckVersionContextSilentServer(t *testing.T) {
	restoreGlobals(t)
	versionCheckTimeout = 200 * time.Millisecond
	server, _ := silentServer(t)
	if err := ReplaceGlobals(elasticsearch.Config{Addresses: []string{server.URL}, MaxRetries: 0}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := CheckVersionContext(ctx); err == nil {
		t.Fatal("the version check of a server which never answers must fail")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("the version check must honour the context deadline, took %s", elapsed)
	}

	start = time.Now()
	if err := CheckVersion(); err == nil {
		t.Fatal("the version check of a server which never answers must fail")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("CheckVersion must be bounded by its timeout, took %s", elapsed)
	}
}
