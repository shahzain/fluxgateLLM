package httpx_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/fluxgate-llm/fluxgate-llm/internal/httpx"
)

func newH2CServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	ts := httptest.NewUnstartedServer(h)
	ts.Config.Protocols = httpx.ServerProtocols(true)
	ts.Start()
	t.Cleanup(ts.Close)
	return ts
}

func h2cClient() *http.Client {
	return &http.Client{Transport: httpx.UseH2C(&http.Transport{})}
}

func TestH2CRoundTripAndHTTP1Fallback(t *testing.T) {
	ts := newH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Proto", r.Proto)
	}))
	resp, err := h2cClient().Get(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("h2c client got proto %q, want HTTP/2", resp.Proto)
	}
	resp, err = (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Get(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.ProtoMajor != 1 {
		t.Fatalf("plain client got proto %q, want HTTP/1.1", resp.Proto)
	}
}

// Spike: on an h2 stream, a client that stops reading must make a flush with
// a write deadline fail (flow-control window full), not park forever.
func TestH2CWriteDeadlineFiresOnFrozenReader(t *testing.T) {
	flushErr := make(chan error, 1)
	ts := newH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		chunk := make([]byte, 16<<10)
		for {
			if err := rc.SetWriteDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
				flushErr <- err
				return
			}
			if _, err := w.Write(chunk); err == nil {
				err = rc.Flush()
				if err == nil {
					continue
				}
				flushErr <- err
				return
			} else {
				flushErr <- err
				return
			}
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL, nil)
	resp, err := h2cClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() // never read the body
	select {
	case err := <-flushErr:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Logf("flush failed with %v (not ErrDeadlineExceeded, still unblocked)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("h2 write deadline never fired for a frozen reader")
	}
}

// Spike: client cancellation (RST_STREAM) must cancel the handler's context.
func TestH2CClientCancelCancelsRequestContext(t *testing.T) {
	done := make(chan struct{})
	started := make(chan struct{})
	ts := newH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		http.NewResponseController(w).Flush()
		close(started)
		<-r.Context().Done()
		close(done)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL, nil)
	resp, err := h2cClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler context not cancelled after client RST_STREAM")
	}
}
