package chaos

import "net/http"

func fuzzRequest(req *http.Request) *http.Request {
	markInjected(req)
	clone := req.Clone(req.Context())
	if clone.Header == nil {
		clone.Header = make(http.Header)
	}
	clone.Header.Set("X-Chaos-Fuzz", "true")
	// The value can travel over HTTP but is malformed as a media type.
	clone.Header.Set("Content-Type", "application/json; charset=")
	return clone
}
