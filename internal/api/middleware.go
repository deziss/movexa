package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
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

	"github.com/deziss/movexa/internal/auth"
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

// Auth checks `Authorization: Bearer <token>` against, in order of cost,
// the three credential kinds this server accepts:
//
//  1. MOVEXA_API_TOKEN — a static shared secret, constant-time compared.
//     The local break-glass credential, and the only one that yields the
//     "admin" role (see RequireRole below, and internal/auth's package doc
//     comment on why no external identity provider may grant it).
//  2. An HMAC JWT signed with MOVEXA_JWT_SECRET. Movexa's own tokens: the
//     dev stack's hand-rolled ones and the ones POST /api/v1/auth/login
//     mints after a successful LDAP bind.
//  3. An asymmetrically-signed OIDC ID token from the configured issuer,
//     verified against its JWKS (internal/auth.OIDCVerifier).
//
// Path 2 and path 3 are strictly separate verifiers with disjoint algorithm
// allow-lists, never one keyfunc that picks a key by looking at the token's
// own `alg` header. Merging them would reintroduce the algorithm-confusion
// attack: an attacker takes the issuer's public key out of the (public) JWKS,
// signs a token of their choosing with HS256 using those bytes as the secret,
// and a merged verifier hands back that same key and validates it. So the
// HMAC branch below accepts *only* HMAC, and the OIDC branch accepts only
// RS/PS/ES — and rejects `alg: none` explicitly on top of that.
func (s *Server) Auth(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if !strings.HasPrefix(got, prefix) {
			tokenQuery := r.URL.Query().Get("token")
			if tokenQuery != "" {
				got = prefix + tokenQuery
			} else {
				if s.apiToken == "" && s.jwtSecret == "" && s.oidc == nil {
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

		// 2. Check a locally-minted HMAC JWT. The signing-method assertion
		// here is load-bearing in both directions: it keeps an RS256 token
		// from being verified with the shared secret as a public key, and —
		// more importantly — keeps this branch from ever being handed an
		// asymmetric key at all. An OIDC token falls through this branch with
		// an error and is picked up by branch 3.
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

		// 3. Check an OIDC ID token against the configured issuer's JWKS.
		// Last because it is the only branch that can touch the network (on a
		// cold or rotated key cache), so a request presenting one of the two
		// cheap credentials never pays for it.
		if s.oidc != nil {
			identity, err := s.oidc.Verify(r.Context(), token)
			switch {
			case err == nil:
				principal := Principal{Sub: identity.Subject, Roles: identity.Roles}
				ctx := context.WithValue(r.Context(), principalContextKey, principal)
				next(w, r.WithContext(ctx))
				return
			case errors.Is(err, auth.ErrUnavailable):
				// A 401 here would send an operator hunting a credential bug
				// when the real fault is that their IdP (or the network path
				// to it) is down. The token may well be perfectly valid, so
				// 503 is the honest answer.
				log.Printf("api: OIDC verification could not be completed for issuer %s: %v", s.oidc.Issuer(), err)
				writeError(w, http.StatusServiceUnavailable, "identity provider unavailable")
				return
			default:
				// Logged, not returned: the detail ("wrong audience", "no such
				// kid") is useful to the operator and an oracle to everyone
				// else. The caller gets the same flat 401 as every other
				// failure below.
				log.Printf("api: OIDC token rejected: %v", err)
			}
		}

		writeError(w, http.StatusUnauthorized, "invalid bearer token")
	})
}

// RequireRole returns middleware asserting the request's Principal holds
// role.
//
// Note the "admin" clause below: it is not one role among many, it satisfies
// *every* role check. That makes it a wildcard, and a wildcard is only safe
// while the set of things that can produce it stays small and local — here,
// exactly one thing does: a successful MOVEXA_API_TOKEN compare in Auth.
// Neither identity provider added in Phase 7 can mint it (internal/auth's
// ParseRoleMap rejects a mapping targeting it, and applyRoleMap filters it
// out regardless), because a directory group or IdP claim named "admin" would
// otherwise turn "can create a group in the corporate IdP" into "controls
// every mutating Movexa route".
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

// limiterSet is a per-IP token-bucket registry. Unlike the package-level
// visitors map above it is owned by a Server instance, so two Servers in one
// process (and two tests in one test binary) do not share a budget.
type limiterSet struct {
	mu    sync.Mutex
	limit rate.Limit
	burst int
	byIP  map[string]*rate.Limiter
}

func newLimiterSet(limit rate.Limit, burst int) *limiterSet {
	return &limiterSet{limit: limit, burst: burst, byIP: map[string]*rate.Limiter{}}
}

func (l *limiterSet) allow(ip string) bool {
	l.mu.Lock()
	limiter, ok := l.byIP[ip]
	if !ok {
		limiter = rate.NewLimiter(l.limit, l.burst)
		l.byIP[ip] = limiter
	}
	l.mu.Unlock()
	return limiter.Allow()
}

// Login rate limit. The general RateLimit above allows 100 rps, which is a
// comfortable budget for an online password-spray *and* for the one
// unauthenticated route that does real work per request (an LDAP bind plus an
// audit-log INSERT). Two per second with a burst of five is generous for a
// human logging in and useless for a spray.
const (
	loginRateLimit = rate.Limit(2)
	loginRateBurst = 5
)

// RateLimitLogin enforces the login-specific per-IP rate limit. Layered on
// top of RateLimit rather than replacing it.
func (s *Server) RateLimitLogin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		if !s.loginLimiter.allow(ip) {
			writeError(w, http.StatusTooManyRequests, "too many login attempts")
			return
		}
		next.ServeHTTP(w, r)
	})
}
