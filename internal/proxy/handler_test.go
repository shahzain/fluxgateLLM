package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTenantFromRequest(t *testing.T) {
	cases := []struct {
		name      string
		auth, hdr string
		want      string
		wantOK    bool
	}{
		{"bearer", "Bearer fg_acme_s3cret", "", "acme", true},
		{"secret with underscores", "Bearer fg_acme_a_b_c", "", "acme", true},
		{"header fallback", "", "demo", "demo", true},
		{"bearer wins over header", "Bearer fg_acme_x", "demo", "acme", true},
		{"malformed bearer falls back to header", "Bearer nonsense", "demo", "demo", true},
		{"missing secret", "Bearer fg_acme_", "", "", false},
		{"missing tenant", "Bearer fg__secret", "", "", false},
		{"no creds", "", "", "", false},
		{"non-bearer scheme", "Basic abc", "", "", false},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		if c.auth != "" {
			r.Header.Set("Authorization", c.auth)
		}
		if c.hdr != "" {
			r.Header.Set("X-Fluxgate-Tenant", c.hdr)
		}
		got, ok := tenantFromRequest(r)
		if got != c.want || ok != c.wantOK {
			t.Errorf("%s: got (%q,%v), want (%q,%v)", c.name, got, ok, c.want, c.wantOK)
		}
	}
}

func TestRetryAfterSecondsRoundsUpWithFloorOfOne(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0: "1", time.Millisecond: "1", time.Second: "1", 1001 * time.Millisecond: "2", 59*time.Second + time.Nanosecond: "60",
	} {
		if got := retryAfterSeconds(d); got != want {
			t.Errorf("%v: got %s want %s", d, got, want)
		}
	}
}

func TestStatusRecorderUnwrapsForResponseController(t *testing.T) {
	rec := httptest.NewRecorder()
	sr := &statusRecorder{ResponseWriter: rec}
	// http.NewResponseController finds Flush through Unwrap: this is how
	// buffer.Run keeps working behind the middleware chain.
	if err := http.NewResponseController(sr).Flush(); err != nil {
		t.Fatalf("Flush through Unwrap: %v", err)
	}
	if !rec.Flushed {
		t.Fatal("flush did not reach the real writer")
	}
	sr.Write([]byte("x"))
	if sr.status != http.StatusOK {
		t.Fatalf("status = %d", sr.status)
	}
}

func TestValidRequestID(t *testing.T) {
	for id, want := range map[string]bool{"abc-123_x.y": true, "": false, "a b": false, "a\nb": false, string(make([]byte, 65)): false} {
		if validRequestID(id) != want {
			t.Errorf("%q: want %v", id, want)
		}
	}
}
