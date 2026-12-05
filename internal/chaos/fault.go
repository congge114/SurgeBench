package chaos

import (
	"errors"
	"net/http"
)

// ErrChaosInjected indicates that the middleware dropped a request.
var ErrChaosInjected = errors.New("request dropped by chaos transport")

func dropRequest(req *http.Request) (*http.Response, error) {
	markInjected(req)
	closeRequestBody(req)
	return nil, ErrChaosInjected
}
