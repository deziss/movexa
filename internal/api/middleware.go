package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

// Principal is the authenticated identity Auth attaches to a request's
// context.
type Principal struct {
	Sub   string
	Roles []string
}

// RoleOperator is the one role name Phase 1's mutating routes are wrapped
// with.
const RoleOperator = "operator"

type principalContextKeyType struct{}

var principalContextKey principalContextKeyType

// PrincipalFromContext returns the request's authenticated Principal.
func PrincipalFromContext(ctx context.Context) Principal {
	p, _ := ctx.Value(principalContextKey).(Principal)
	return p
}

// Auth checks `Authorization: Bearer <token>` against the server's
// configured MOVEXA_API_TOKEN or a valid JWT.
func (s *Server) Auth(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if !strings.HasPrefix(got, prefix) {
			tokenQuery := r.URL.Query().Get("token")
			if tokenQuery != "" {
				got = prefix + tokenQuery
			} else {
				if s.apiToken == "" && s.jwtSecret == "" {
					writeError(w, http.StatusUnauthorized, "server has no auth configured; refusing protected requests")
					return
				}
				writeError(w, http.StatusUnauthorized, "missing bearer token")
				return
			}
		}
		token := strings.TrimPrefix(got, prefix)

		// 1. Check static token
		if s.apiToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.apiToken)) == 1 {
			principal := Principal{Sub: "api-token", Roles: []string{"admin"}}
			ctx := context.WithValue(r.Context(), principalContextKey, principal)
			next(w, r.WithContext(ctx))
			return
		}

		// 2. Check JWT
		if s.jwtSecret != "" {
			parsed, err := jwt.Parse(token, func(t *jwt.Token) (interface{}, error) {
				if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
					return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
				}
				return []byte(s.jwtSecret), nil
			})
			if err == nil && parsed.Valid {
				claims, ok := parsed.Claims.(jwt.MapClaims)
				if ok {
					sub, _ := claims["sub"].(string)
					var roles []string
					if rolesRaw, ok := claims["roles"].([]interface{}); ok {
						for _, roleRaw := range rolesRaw {
							if role, ok := roleRaw.(string); ok {
								roles = append(roles, role)
							}
						}
					}
					if sub != "" {
						principal := Principal{Sub: sub, Roles: roles}
						ctx := context.WithValue(r.Context(), principalContextKey, principal)
						next(w, r.WithContext(ctx))
						return
					}
				}
			}
		}

		writeError(w, http.StatusUnauthorized, "invalid bearer token")
	})
}

// RequireRole returns middleware asserting the request's Principal holds role.
func RequireRole(role string) func(http.HandlerFunc) http.Handler {
	return func(next http.HandlerFunc) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := PrincipalFromContext(r.Context())
			hasRole := false
			for _, userRole := range p.Roles {
				if userRole == role || userRole == "admin" {
					hasRole = true
					break
				}
			}
			if !hasRole {
				writeError(w, http.StatusForbidden, "forbidden: required role %s", role)
				return
			}
			next(w, r)
		})
	}
}

// audit journals one mutating operation via store.InsertAuditLog
func (s *Server) audit(ctx context.Context, action, target string, meta map[string]any) {
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		metaJSON = []byte("{}")
	}
	actor := PrincipalFromContext(ctx).Sub
	if actor == "" {
		actor = "unknown"
	}
	if err := s.store.InsertAuditLog(ctx, actor, action, target, metaJSON); err != nil {
		log.Printf("api: audit log insert failed (actor=%s action=%s target=%s): %v", actor, action, target, err)
	}
}

// ---------------------------------------------------------------------------
// Robustness Middlewares
// ---------------------------------------------------------------------------

// Recoverer gracefully handles panics to prevent the server from crashing.
func Recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				log.Printf("api: panic recovered: %v", err)
				writeError(w, http.StatusInternalServerError, "Internal Server Error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// RequestID injects a unique X-Request-Id header into the request and response.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-Id")
		if reqID == "" {
			reqID = uuid.NewString()
			r.Header.Set("X-Request-Id", reqID)
		}
		w.Header().Set("X-Request-Id", reqID)
		next.ServeHTTP(w, r)
	})
}

// Logger logs the request details including latency.
func Logger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := r.Header.Get("X-Request-Id")
		log.Printf("api: [%s] started %s %s", reqID, r.Method, r.URL.Path)

		// simple response wrapper to capture status
		rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)

		latency := time.Since(start)
		log.Printf("api: [%s] completed %s %s with %d in %v", reqID, r.Method, r.URL.Path, rw.status, latency)
	})
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	return rw.ResponseWriter.Write(b)
}

func (rw *responseWriter) WriteHeader(status int) {
	rw.status = status
	rw.ResponseWriter.WriteHeader(status)
}

func (rw *responseWriter) Flush() {
	if f, ok := rw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// RateLimiter wraps endpoints with a simple IP-based token bucket rate limiter.
var (
	visitors = make(map[string]*rate.Limiter)
	mu       sync.Mutex
)

// getVisitor returns the rate limiter for a given IP.
func getVisitor(ip string) *rate.Limiter {
	mu.Lock()
	defer mu.Unlock()
	limiter, exists := visitors[ip]
	if !exists {
		// 100 requests per second, burst of 200
		limiter = rate.NewLimiter(100, 200)
		visitors[ip] = limiter
	}
	return limiter
}

// RateLimit middleware enforces the rate limit.
func RateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		limiter := getVisitor(ip)
		if !limiter.Allow() {
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}
