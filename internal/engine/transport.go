package engine

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"github.com/yourname/pulsechaos/internal/chaos"
)

func newTransport(cfg Config, maxVUs int) http.RoundTripper {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          maxVUs * 2,
		MaxIdleConnsPerHost:   maxVUs,
		MaxConnsPerHost:       maxVUs,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    true,
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: cfg.InsecureSkipTLS},
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if cfg.Chaos.Enabled {
		return chaos.NewChaosTransport(transport, cfg.Chaos)
	}
	return transport
}
