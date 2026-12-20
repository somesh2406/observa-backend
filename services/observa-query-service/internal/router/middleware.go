package router

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"runtime/debug"
	"strings"
	"time"

	"github.com/observa-platform/observa/services/observa-query-service/internal/domain"
	"github.com/observa-platform/observa/services/observa-query-service/internal/handler"
	"github.com/observa-platform/observa/services/observa-query-service/internal/platform/requestid"
)

// requestID adopts a well-formed X-Request-Id (for example from the
// gateway) or generates one, and echoes it in the response.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(requestid.Header)
		if !requestid.Valid(id) {
			id = requestid.New()
		}
		w.Header().Set(requestid.Header, id)
		next.ServeHTTP(w, r.WithContext(requestid.With(r.Context(), id)))
	})
}

func recoverPanics(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered == http.ErrAbortHandler {
				panic(recovered)
			}
			logger.LogAttrs(r.Context(), slog.LevelError, "panic while handling request",
				slog.String("request_id", requestid.From(r.Context())),
				slog.Any("panic", recovered),
				slog.String("stack", string(debug.Stack())),
			)
			handler.WriteError(w, r, http.StatusInternalServerError, "internal_error", "The request could not be processed")
		}()
		next.ServeHTTP(w, r)
	})
}

func securityHeaders(tenantHeader string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		// Responses are tenant-specific: never store them in shared caches.
		h.Set("Cache-Control", "no-store")
		h.Set("Vary", tenantHeader)
		next.ServeHTTP(w, r)
	})
}

// deadline bounds the whole request, including queueing for a query slot.
func deadline(timeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requestLog collects fields set deeper in the chain for the access log.
type requestLog struct{ tenant string }

type requestLogKey struct{}

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (s *statusRecorder) WriteHeader(status int) {
	if s.status == 0 {
		s.status = status
	}
	if status == handler.StatusClientClosedRequest {
		return // recorded for logging only
	}
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += n
	return n, err
}

// accessLog writes one structured record per request. It is the innermost
// middleware so that it observes the route pattern chosen by the mux.
func accessLog(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		info := &requestLog{}
		recorder := &statusRecorder{ResponseWriter: w}
		r = r.WithContext(context.WithValue(r.Context(), requestLogKey{}, info))

		next.ServeHTTP(recorder, r)

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		level := slog.LevelInfo
		if status >= 500 {
			level = slog.LevelWarn
		}
		attrs := []slog.Attr{
			slog.String("request_id", requestid.From(r.Context())),
			slog.String("method", r.Method),
			slog.String("route", r.Pattern), // pattern, not the raw path: no identifiers in logs
			slog.Int("status", status),
			slog.Float64("duration_ms", float64(time.Since(started).Microseconds())/1000),
			slog.Int("response_bytes", recorder.bytes),
		}
		if info.tenant != "" {
			attrs = append(attrs, slog.String("tenant_id", info.tenant))
		}
		logger.LogAttrs(r.Context(), level, "http request", attrs...)
	})
}

// TenantScope establishes the request's tenant from the trusted identity
// header.
//
// Trust model: the gateway validates the caller's JWT and overwrites the
// tenant header from its tenant_id claim (deploy/gateway/security-policy
// .yaml.tmpl). The header is therefore only meaningful when the request
// came from the gateway, so it is honoured only from a peer inside
// trustedProxies; any other peer is rejected before the header is read.
// The service must not be reachable except through the gateway.
//
// developmentTenant, when non-empty, replaces the header: every request is
// scoped to that configured tenant. Config validation allows this only in
// the development environment. The peer check still applies.
func TenantScope(header string, trustedProxies []netip.Prefix, developmentTenant string, logger *slog.Logger) func(http.Handler) http.Handler {
	canonical := http.CanonicalHeaderKey(header)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !peerTrusted(r.RemoteAddr, trustedProxies) {
				logger.LogAttrs(r.Context(), slog.LevelWarn, "request from untrusted peer rejected",
					slog.String("request_id", requestid.From(r.Context())))
				handler.WriteError(w, r, http.StatusForbidden, "untrusted_peer", "Requests must arrive through the trusted gateway")
				return
			}
			if developmentTenant != "" {
				scope(w, r, next, developmentTenant)
				return
			}
			values := r.Header.Values(canonical)
			if len(values) != 1 {
				handler.WriteError(w, r, http.StatusUnauthorized, "missing_tenant_identity", "A verified tenant identity is required")
				return
			}
			tenant := strings.TrimSpace(values[0])
			if !domain.ValidIdentifier(tenant) {
				handler.WriteError(w, r, http.StatusUnauthorized, "missing_tenant_identity", "A verified tenant identity is required")
				return
			}
			scope(w, r, next, tenant)
		})
	}
}

// scope runs next with tenant as the request's authorized tenant.
func scope(w http.ResponseWriter, r *http.Request, next http.Handler, tenant string) {
	if info, ok := r.Context().Value(requestLogKey{}).(*requestLog); ok {
		info.tenant = tenant
	}
	next.ServeHTTP(w, r.WithContext(domain.WithTenant(r.Context(), domain.TenantID(tenant))))
}

func peerTrusted(remoteAddr string, trusted []netip.Prefix) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	for _, prefix := range trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}
