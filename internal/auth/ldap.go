package auth

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/go-ldap/ldap/v3"
)

// LDAPAuthenticator authenticates a username/password pair against a
// directory and resolves the caller's group memberships into Movexa roles.
//
// # Bind, never compare
//
// Authenticate binds to the directory *as the user* with the supplied
// password and lets the directory server decide. It never reads
// userPassword and compares hashes itself. That is not a stylistic
// preference: reading the hash means (a) the service account needs read
// access to every user's password material, turning one compromised
// credential into the whole directory's password database, (b) Movexa would
// have to reimplement {SSHA}/{CRYPT}/{ARGON2} comparison and the
// constant-time discipline around it, and (c) it silently bypasses whatever
// the directory itself enforces on a bind — password policy, account
// lockout, expiry, "must change at next login". A bind gets all of that for
// free and correctly.
//
// # Empty passwords
//
// An LDAP simple bind with a DN and a zero-length password is not a failed
// authentication — RFC 4513 §5.1.2 defines it as an *unauthenticated* bind
// request, and a default-configured OpenLDAP answers it with success. A
// naive "did the bind succeed?" check therefore accepts any existing
// username with no password at all. Authenticate rejects an empty password
// before it opens a socket (see the check in Authenticate), and
// bindAsUser additionally sets AllowEmptyPassword false on the bind request.
//
// # Filter injection
//
// The username reaches the directory inside a search filter, so it is an
// injection sink exactly like SQL. `(uid=*)` matches every user;
// `alice)(|(uid=*` restructures the filter entirely. Every value
// interpolated into a filter here goes through ldap.EscapeFilter first (RFC
// 4515 escaping of `\ * ( )` and NUL), and the filter template is a
// %s-placeholder string the operator controls, substituted by
// strings.ReplaceAll rather than fmt.Sprintf so a stray `%` in an operator's
// template cannot turn into a format verb.
type LDAPAuthenticator struct {
	cfg LDAPConfig
	// dial is the connection factory, overridable in tests. Production value
	// is dialLDAP.
	dial func(ctx context.Context, cfg LDAPConfig) (ldapConn, error)
}

// ldapConn is the slice of *ldap.Conn this package uses, extracted as an
// interface purely so tests can stub it. Kept deliberately narrow.
type ldapConn interface {
	Bind(username, password string) error
	SimpleBind(*ldap.SimpleBindRequest) (*ldap.SimpleBindResult, error)
	Search(*ldap.SearchRequest) (*ldap.SearchResult, error)
	Close() error
}

// LDAPConfig is the operator-supplied directory configuration. Build it from
// the environment with LDAPConfigFromEnv.
type LDAPConfig struct {
	// URL is the directory URL: ldap://host:port or ldaps://host:port.
	URL string

	// BindDN / BindPassword are the service account used for the *search*
	// that resolves a username to a DN, and for the group search afterwards.
	// Leave BindDN empty to search anonymously (some directories permit it;
	// most enterprise ones do not). BindPassword accepts the `env:VAR`
	// secret-reference form.
	BindDN       string
	BindPassword string

	// BaseDN is the subtree searched for users.
	BaseDN string

	// UserFilter is the user search filter template; `%s` is replaced with
	// the escaped username. Default "(uid=%s)" suits OpenLDAP/inetOrgPerson;
	// Active Directory typically wants "(sAMAccountName=%s)".
	UserFilter string

	// GroupBaseDN is the subtree searched for groups; defaults to BaseDN.
	GroupBaseDN string

	// GroupFilter is the group search filter template; every `%s` is
	// replaced with the escaped *user DN*. The default covers the three
	// common schemas at once: groupOfNames (member), groupOfUniqueNames
	// (uniqueMember) and posixGroup (memberUid).
	GroupFilter string

	// GroupNameAttr is the attribute whose value is matched against the role
	// map — "cn" by default. Matching on the group's short name rather than
	// its full DN keeps MOVEXA_LDAP_ROLE_MAP readable.
	GroupNameAttr string

	// RoleMap is the group-to-Movexa-role mapping from ParseRoleMap.
	RoleMap map[string][]string

	// TenantAttr is the attribute on the USER's directory entry whose value
	// names the caller's Movexa tenant (e.g. "movexaTenant", or a repurposed
	// "departmentNumber"/"o"). Empty means "do not look for one", in which
	// case DefaultTenant is the only source.
	TenantAttr string

	// DefaultTenant is the tenant name used when TenantAttr is unset or the
	// user's entry does not carry it. Empty means there is no fallback, and a
	// user with no resolvable tenant is REJECTED by internal/api rather than
	// admitted tenant-less — an unconfigured directory must not be able to
	// hand out cross-tenant access by omission.
	DefaultTenant string

	// StartTLS upgrades a plain ldap:// connection with STARTTLS.
	StartTLS bool

	// Timeout bounds the whole authenticate exchange.
	Timeout time.Duration
}

// Environment variables this provider reads.
const (
	EnvLDAPURL           = "MOVEXA_LDAP_URL"
	EnvLDAPBindDN        = "MOVEXA_LDAP_BIND_DN"
	EnvLDAPBindPassword  = "MOVEXA_LDAP_BIND_PASSWORD"
	EnvLDAPBaseDN        = "MOVEXA_LDAP_BASE_DN"
	EnvLDAPUserFilter    = "MOVEXA_LDAP_USER_FILTER"
	EnvLDAPGroupBaseDN   = "MOVEXA_LDAP_GROUP_BASE_DN"
	EnvLDAPGroupFilter   = "MOVEXA_LDAP_GROUP_FILTER"
	EnvLDAPGroupNameAttr = "MOVEXA_LDAP_GROUP_NAME_ATTR"
	EnvLDAPRoleMap       = "MOVEXA_LDAP_ROLE_MAP"
	EnvLDAPTenantAttr    = "MOVEXA_LDAP_TENANT_ATTR"
	EnvLDAPDefaultTenant = "MOVEXA_LDAP_DEFAULT_TENANT"
	EnvLDAPStartTLS      = "MOVEXA_LDAP_START_TLS"
	EnvLDAPTimeout       = "MOVEXA_LDAP_TIMEOUT"
)

const (
	defaultUserFilter    = "(uid=%s)"
	defaultGroupFilter   = "(|(member=%s)(uniqueMember=%s)(memberUid=%s))"
	defaultGroupNameAttr = "cn"
	defaultLDAPTimeout   = 10 * time.Second

	// maxGroupResults caps how many group entries one lookup may return. A
	// user in ten thousand groups is a directory problem, not a reason to
	// allocate.
	maxGroupResults = 256
)

// LDAPConfigFromEnv builds an LDAPConfig from the environment. enabled
// reports whether the operator asked for LDAP at all (MOVEXA_LDAP_URL set);
// err is non-nil when they asked for it but the configuration is unusable.
func LDAPConfigFromEnv() (cfg LDAPConfig, enabled bool, err error) {
	rawURL := envOr(EnvLDAPURL, "")
	if rawURL == "" {
		return LDAPConfig{}, false, nil
	}
	cfg = LDAPConfig{
		URL:           rawURL,
		BindDN:        envOr(EnvLDAPBindDN, ""),
		BaseDN:        envOr(EnvLDAPBaseDN, ""),
		UserFilter:    envOr(EnvLDAPUserFilter, defaultUserFilter),
		GroupBaseDN:   envOr(EnvLDAPGroupBaseDN, ""),
		GroupFilter:   envOr(EnvLDAPGroupFilter, defaultGroupFilter),
		GroupNameAttr: envOr(EnvLDAPGroupNameAttr, defaultGroupNameAttr),
		TenantAttr:    envOr(EnvLDAPTenantAttr, ""),
		DefaultTenant: envOr(EnvLDAPDefaultTenant, ""),
		StartTLS:      strings.EqualFold(envOr(EnvLDAPStartTLS, "false"), "true"),
		Timeout:       envDurationOr(EnvLDAPTimeout, defaultLDAPTimeout),
	}
	if cfg.BindPassword, err = resolveSecretRef(envOr(EnvLDAPBindPassword, "")); err != nil {
		return LDAPConfig{}, true, err
	}
	if cfg.RoleMap, err = ParseRoleMap(envOr(EnvLDAPRoleMap, "")); err != nil {
		return LDAPConfig{}, true, err
	}
	return cfg, true, nil
}

// NewLDAPAuthenticator validates cfg and returns an authenticator. No
// connection is opened here — the directory is dialed per authentication
// attempt, so a directory that was down at startup does not need a Movexa
// restart to become usable again. (A pooled connection would be a
// performance win and a correctness hazard: this code re-binds the same
// connection under two different identities, and a pool would let those
// bind states leak between unrelated callers.)
func NewLDAPAuthenticator(cfg LDAPConfig) (*LDAPAuthenticator, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: %s is required", EnvLDAPURL)
	}
	u, err := url.Parse(cfg.URL)
	if err != nil || (u.Scheme != "ldap" && u.Scheme != "ldaps") || u.Host == "" {
		return nil, fmt.Errorf("auth: %s = %q is not an ldap:// or ldaps:// URL", EnvLDAPURL, cfg.URL)
	}
	if cfg.BaseDN == "" {
		return nil, fmt.Errorf("auth: %s is required when %s is set", EnvLDAPBaseDN, EnvLDAPURL)
	}
	if cfg.UserFilter == "" {
		cfg.UserFilter = defaultUserFilter
	}
	if !strings.Contains(cfg.UserFilter, "%s") {
		return nil, fmt.Errorf("auth: %s = %q contains no %%s placeholder for the username",
			EnvLDAPUserFilter, cfg.UserFilter)
	}
	if cfg.GroupFilter == "" {
		cfg.GroupFilter = defaultGroupFilter
	}
	if !strings.Contains(cfg.GroupFilter, "%s") {
		return nil, fmt.Errorf("auth: %s = %q contains no %%s placeholder for the user DN",
			EnvLDAPGroupFilter, cfg.GroupFilter)
	}
	if cfg.GroupBaseDN == "" {
		cfg.GroupBaseDN = cfg.BaseDN
	}
	if cfg.GroupNameAttr == "" {
		cfg.GroupNameAttr = defaultGroupNameAttr
	}
	if cfg.BindDN != "" && cfg.BindPassword == "" {
		return nil, fmt.Errorf("auth: %s is set but %s resolved to an empty value; an empty password on a "+
			"bind DN is an RFC 4513 unauthenticated bind, not a service-account login",
			EnvLDAPBindDN, EnvLDAPBindPassword)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultLDAPTimeout
	}
	return &LDAPAuthenticator{cfg: cfg, dial: dialLDAP}, nil
}

// Authenticate resolves username to a DN, binds as that DN with password,
// then resolves the user's groups into Movexa roles.
//
// password is never logged, never included in a returned error, and never
// stored. Every authentication failure — unknown user, wrong password,
// ambiguous username — returns ErrInvalidCredentials with no detail the
// caller can use to distinguish them; the operator's own log gets the
// wrapped detail.
func (a *LDAPAuthenticator) Authenticate(ctx context.Context, username, password string) (Identity, error) {
	// Guard rail #1, and the load-bearing one: an empty password must never
	// reach a bind. See the type's doc comment — a directory answers
	// DN + "" with success, so passing it through is a straight auth bypass
	// for every username an attacker can guess.
	if password == "" {
		return Identity{}, fmt.Errorf("%w: empty password", ErrInvalidCredentials)
	}
	if strings.TrimSpace(username) == "" {
		return Identity{}, fmt.Errorf("%w: empty username", ErrInvalidCredentials)
	}
	// A NUL in the username would be escaped harmlessly by EscapeFilter, but
	// there is no legitimate reason for one and rejecting outright keeps it
	// out of DN comparisons and log lines too.
	if strings.ContainsRune(username, 0) {
		return Identity{}, fmt.Errorf("%w: username contains a NUL byte", ErrInvalidCredentials)
	}

	ctx, cancel := context.WithTimeout(ctx, a.cfg.Timeout)
	defer cancel()

	conn, err := a.dial(ctx, a.cfg)
	if err != nil {
		return Identity{}, fmt.Errorf("%w: dial %s: %v", ErrUnavailable, a.cfg.URL, err)
	}
	defer conn.Close()

	// Bind as the service account (or stay anonymous) for the user search.
	if err := a.bindService(conn); err != nil {
		return Identity{}, fmt.Errorf("%w: service bind as %q: %v", ErrUnavailable, a.cfg.BindDN, err)
	}

	userDN, tenantName, err := a.findUser(conn, username)
	if err != nil {
		return Identity{}, err
	}

	// Bind as the user. This is the actual authentication.
	if err := bindAsUser(conn, userDN, password); err != nil {
		return Identity{}, fmt.Errorf("%w: bind as %q failed", ErrInvalidCredentials, userDN)
	}

	// Re-bind as the service account before the group search: the user's own
	// bind state may not be permitted to read the group subtree, and after a
	// successful user bind the connection is authenticated *as the user*.
	// Failing to re-bind would silently return "no groups" (hence no roles)
	// for a perfectly valid login on a directory with restrictive group ACLs.
	if err := a.bindService(conn); err != nil {
		return Identity{}, fmt.Errorf("%w: re-bind as %q after user bind: %v", ErrUnavailable, a.cfg.BindDN, err)
	}

	groups, err := a.findGroups(conn, userDN)
	if err != nil {
		return Identity{}, err
	}

	if tenantName == "" {
		tenantName = a.cfg.DefaultTenant
	}
	return Identity{
		Subject: userDN,
		Roles:   applyRoleMap(groups, a.cfg.RoleMap),
		// Reported by NAME and deliberately unvalidated here — this package
		// has no database to check it against. internal/api resolves it and
		// rejects the login if it names no real tenant, so an empty value
		// here is a rejected login, never a tenant-less (cross-tenant) one.
		TenantName: tenantName,
	}, nil
}

// bindService binds conn as the configured service account, or leaves it
// anonymous when no BindDN is configured.
func (a *LDAPAuthenticator) bindService(conn ldapConn) error {
	if a.cfg.BindDN == "" {
		return nil // anonymous search; NewLDAPAuthenticator forbids DN-without-password
	}
	return conn.Bind(a.cfg.BindDN, a.cfg.BindPassword)
}

// bindAsUser performs the authenticating simple bind. AllowEmptyPassword
// stays false so go-ldap refuses a zero-length password even if a future
// caller reaches this function without Authenticate's own guard.
func bindAsUser(conn ldapConn, userDN, password string) error {
	_, err := conn.SimpleBind(&ldap.SimpleBindRequest{
		Username:           userDN,
		Password:           password,
		AllowEmptyPassword: false,
	})
	return err
}

// findUser searches BaseDN for username and returns its DN plus the value of
// cfg.TenantAttr on that entry ("" when TenantAttr is unconfigured or absent
// from the entry).
//
// The tenant attribute is read HERE, off the user's own entry, in the same
// search that resolves the DN — not in a second lookup and not off the group
// entries. Two reasons: it is one round trip instead of two, and it means the
// tenant a caller lands in is a property of the user object the directory
// administrator controls, not of any group whose membership a user might be
// able to influence.
//
// SizeLimit is 2, not 1, on purpose: with a limit of 1 a filter that matches
// many users returns the first one and looks like a clean hit, so an
// over-broad operator filter (or a successful injection past EscapeFilter)
// would authenticate whoever happens to sort first. Asking for two and
// rejecting a second result turns that into a visible error.
func (a *LDAPAuthenticator) findUser(conn ldapConn, username string) (dn, tenant string, err error) {
	filter := renderFilter(a.cfg.UserFilter, username)
	attrs := []string{"dn"}
	if a.cfg.TenantAttr != "" {
		attrs = append(attrs, a.cfg.TenantAttr)
	}
	res, err := conn.Search(&ldap.SearchRequest{
		BaseDN:       a.cfg.BaseDN,
		Scope:        ldap.ScopeWholeSubtree,
		DerefAliases: ldap.NeverDerefAliases,
		SizeLimit:    2,
		TimeLimit:    int(a.cfg.Timeout.Seconds()),
		Filter:       filter,
		Attributes:   attrs,
	})
	if err != nil {
		// A size-limit-exceeded result is data, not an outage: it means the
		// filter matched more users than we asked for, which is exactly the
		// ambiguous case below.
		if ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) {
			return "", "", fmt.Errorf("%w: user filter %s matched more than one entry", ErrInvalidCredentials, filter)
		}
		return "", "", fmt.Errorf("%w: user search in %q: %v", ErrUnavailable, a.cfg.BaseDN, err)
	}
	switch len(res.Entries) {
	case 1:
		entry := res.Entries[0]
		if entry.DN == "" {
			return "", "", fmt.Errorf("%w: user search returned an entry with an empty DN", ErrUnavailable)
		}
		if a.cfg.TenantAttr != "" {
			// GetAttributeValue returns "" for an absent attribute, which is
			// exactly the "fall back to DefaultTenant" signal Authenticate
			// wants. A multi-valued tenant attribute is ambiguous, so the
			// first value wins rather than the search failing.
			tenant = strings.TrimSpace(entry.GetAttributeValue(a.cfg.TenantAttr))
		}
		return entry.DN, tenant, nil
	case 0:
		return "", "", fmt.Errorf("%w: no directory entry matches %s", ErrInvalidCredentials, filter)
	default:
		return "", "", fmt.Errorf("%w: %d directory entries match %s; refusing to guess",
			ErrInvalidCredentials, len(res.Entries), filter)
	}
}

// findGroups returns the GroupNameAttr values of every group userDN belongs
// to. A user in no groups is not an error — they authenticate and hold no
// roles.
func (a *LDAPAuthenticator) findGroups(conn ldapConn, userDN string) ([]string, error) {
	filter := renderFilter(a.cfg.GroupFilter, userDN)
	res, err := conn.Search(&ldap.SearchRequest{
		BaseDN:       a.cfg.GroupBaseDN,
		Scope:        ldap.ScopeWholeSubtree,
		DerefAliases: ldap.NeverDerefAliases,
		SizeLimit:    maxGroupResults,
		TimeLimit:    int(a.cfg.Timeout.Seconds()),
		Filter:       filter,
		Attributes:   []string{a.cfg.GroupNameAttr},
	})
	if err != nil {
		if ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) && res != nil {
			// Keep what we got; a user in >maxGroupResults groups still gets
			// their roles from the groups we did read.
			err = nil
		} else {
			return nil, fmt.Errorf("%w: group search in %q: %v", ErrUnavailable, a.cfg.GroupBaseDN, err)
		}
	}
	var groups []string
	if res == nil {
		return nil, nil
	}
	for _, e := range res.Entries {
		for _, v := range e.GetAttributeValues(a.cfg.GroupNameAttr) {
			if v != "" {
				groups = append(groups, v)
			}
		}
	}
	return groups, nil
}

// renderFilter substitutes every %s in template with the RFC 4515-escaped
// form of value.
//
// strings.ReplaceAll rather than fmt.Sprintf: the template is
// operator-supplied, and Sprintf on a template containing an unrelated `%`
// (a `%` is legal in a DN component, and `%d`/`%!` would be silently
// mangled) produces a corrupted filter with a `%!(EXTRA...)` tail rather
// than an honest one. ReplaceAll also handles the multi-placeholder default
// group filter without needing the argument repeated.
func renderFilter(template, value string) string {
	return strings.ReplaceAll(template, "%s", ldap.EscapeFilter(value))
}

// dialLDAP opens a connection to cfg.URL, honouring ctx's deadline and
// applying STARTTLS when configured.
func dialLDAP(ctx context.Context, cfg LDAPConfig) (ldapConn, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, err
	}
	conn, err := ldap.DialURL(cfg.URL, ldap.DialWithDialer(&net.Dialer{Timeout: cfg.Timeout}))
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		conn.SetTimeout(time.Until(deadline))
	}
	if cfg.StartTLS && u.Scheme == "ldap" {
		if err := conn.StartTLS(&tls.Config{ServerName: u.Hostname(), MinVersion: tls.VersionTLS12}); err != nil {
			conn.Close()
			return nil, fmt.Errorf("starttls: %w", err)
		}
	}
	return conn, nil
}

// IsInvalidCredentials reports whether err is an authentication failure as
// opposed to an availability problem — the distinction internal/api needs to
// choose 401 vs 503. go-ldap's own invalid-credentials result code is folded
// in for callers that get an *ldap.Error from somewhere other than
// Authenticate.
func IsInvalidCredentials(err error) bool {
	if errors.Is(err, ErrInvalidCredentials) {
		return true
	}
	return ldap.IsErrorWithCode(err, ldap.LDAPResultInvalidCredentials)
}
