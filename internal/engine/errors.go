package engine

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"

	"github.com/yourname/pulsechaos/internal/chaos"
	"github.com/yourname/pulsechaos/internal/metrics"
)

func classifyError(err error) metrics.ErrorCategory {
	var dnsErr *net.DNSError
	var networkErr net.Error
	var recordErr tls.RecordHeaderError
	var certErr *tls.CertificateVerificationError
	var alert tls.AlertError
	var unknownAuthority x509.UnknownAuthorityError
	var invalidCert x509.CertificateInvalidError
	var hostnameErr x509.HostnameError

	switch {
	case err == nil:
		return metrics.ErrNone
	case errors.Is(err, chaos.ErrChaosInjected):
		return metrics.ErrChaosDropped
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &networkErr) && networkErr.Timeout():
		return metrics.ErrTimeout
	case connectionRefused(err):
		return metrics.ErrConnRefused
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return metrics.ErrEOF
	case errors.As(err, &dnsErr):
		return metrics.ErrDNS
	case errors.Is(err, http.ErrSchemeMismatch),
		errors.As(err, &recordErr),
		errors.As(err, &certErr),
		errors.As(err, &alert),
		errors.As(err, &unknownAuthority),
		errors.As(err, &invalidCert),
		errors.As(err, &hostnameErr):
		return metrics.ErrTLS
	}
	// The standard library also exposes some handshake failures as plain errors.
	for current := err; current != nil; current = errors.Unwrap(current) {
		message := current.Error()
		if strings.HasPrefix(message, "tls:") || strings.HasPrefix(message, "x509:") ||
			strings.HasPrefix(message, "remote error: tls:") {
			return metrics.ErrTLS
		}
	}
	return metrics.ErrOther
}

func connectionRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || platformConnectionRefused(err)
}
