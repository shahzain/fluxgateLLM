// Package httpx holds small net/http helpers shared by the gateway, the mock
// upstream and the load generator: cleartext HTTP/2 (h2c) protocol selection.
package httpx

import "net/http"

// ServerProtocols returns the protocol set for a listener: HTTP/1.1 always,
// plus cleartext HTTP/2 when h2c is true. The server auto-detects h2c prior
// knowledge connections.
func ServerProtocols(h2c bool) *http.Protocols {
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(h2c)
	return &p
}

// ConfigureServer applies ServerProtocols and the h2 stream cap to srv.
// maxStreams <= 0 leaves the net/http default.
func ConfigureServer(srv *http.Server, h2c bool, maxStreams int) {
	srv.Protocols = ServerProtocols(h2c)
	if h2c && maxStreams > 0 {
		if srv.HTTP2 == nil {
			srv.HTTP2 = &http.HTTP2Config{}
		}
		srv.HTTP2.MaxConcurrentStreams = maxStreams
	}
}

// UseH2C makes tr speak only cleartext HTTP/2 with prior knowledge.
func UseH2C(tr *http.Transport) *http.Transport {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	tr.Protocols = &p
	return tr
}
