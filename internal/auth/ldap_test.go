package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
)

// ---------------------------------------------------------------------------
// Live-directory fixtures
//
// These tests talk to a real OpenLDAP over the network (docker-compose's
// openldap service, ldap://127.0.0.1:3890) and skip entirely when it is
// unreachable — the same convention every connector's tests use, see
// connectors/postgres/postgres_test.go.
//
// The image seeds only the base tree and the admin entry, so each run creates
// its own container OU with uniquely-named users and groups inside it and
// deletes the whole subtree afterwards. Unique names mean a run whose cleanup
// was interrupted (a killed test binary) cannot break the next one, and two
// concurrent runs cannot see each other's fixtures.
// ---------------------------------------------------------------------------

const (
	testLDAPPassword = "correct horse battery staple"
	// A password whose *prefix* is the real one, to catch a truncating or
	// prefix-matching comparison.
	testLDAPWrongPassword = "correct horse battery stapleX"
)

type ldapFixture struct {
	url     string
	baseDN  string
	adminDN string
	adminPW string

	// containerDN is the per-run OU everything else lives under.
	containerDN string
	// aliceUID / aliceDN is a user in the mapped group "…-operators".
	aliceUID string
	aliceDN  string
	// bobUID / bobDN is a user in an unmapped group only: authenticates, holds
	// no roles.
	bobUID string
	bobDN  string
	// operatorsCN is the group mapped to the "operator" role.
	operatorsCN string
	// unmappedCN is a group with no role-map entry.
	unmappedCN string
	// twinsCN is the shared cn of two distinct entries, for the ambiguous-match
	// test.
	twinsCN string
}

// newLDAPFixture dials the dev directory, seeds this run's entries and
// registers their removal. Skips the test when the directory is unreachable.
func newLDAPFixture(t *testing.T) *ldapFixture {
	t.Helper()

	f := &ldapFixture{
		url:     envOr("MOVEXA_TEST_LDAP_URL", "ldap://127.0.0.1:3890"),
		baseDN:  envOr("MOVEXA_TEST_LDAP_BASE_DN", "dc=movexa,dc=dev"),
		adminDN: envOr("MOVEXA_TEST_LDAP_ADMIN_DN", "cn=admin,dc=movexa,dc=dev"),
		adminPW: envOr("MOVEXA_TEST_LDAP_ADMIN_PASSWORD", "adminpassword"),
	}

	conn, err := ldap.DialURL(f.url, ldap.DialWithDialer(&netDialer))
	if err != nil {
		t.Skipf("no reachable test LDAP at %s: %v", f.url, err)
	}
	conn.SetTimeout(10 * time.Second)
	if err := conn.Bind(f.adminDN, f.adminPW); err != nil {
		conn.Close()
		t.Skipf("test LDAP at %s did not accept the admin bind as %s: %v", f.url, f.adminDN, err)
	}
	t.Cleanup(func() { conn.Close() })

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	f.containerDN = "ou=movexa-test-" + suffix + "," + f.baseDN
	f.aliceUID = "alice-" + suffix
	f.bobUID = "bob-" + suffix
	f.operatorsCN = "movexa-operators-" + suffix
	f.unmappedCN = "corp-everyone-" + suffix
	f.twinsCN = "twin-" + suffix

	f.aliceDN = "uid=" + f.aliceUID + "," + f.containerDN
	f.bobDN = "uid=" + f.bobUID + "," + f.containerDN

	// Entries are created parent-first and torn down child-first: LDAP has no
	// cascading delete, a non-leaf entry cannot be removed.
	var created []string
	add := func(dn string, attrs map[string][]string) {
		t.Helper()
		req := ldap.NewAddRequest(dn, nil)
		for name, vals := range attrs {
			req.Attribute(name, vals)
		}
		if err := conn.Add(req); err != nil {
			t.Fatalf("seed %s: %v", dn, err)
		}
		created = append(created, dn)
	}
	t.Cleanup(func() {
		for i := len(created) - 1; i >= 0; i-- {
			if err := conn.Del(ldap.NewDelRequest(created[i], nil)); err != nil {
				t.Logf("cleanup: delete %s: %v", created[i], err)
			}
		}
	})

	add(f.containerDN, map[string][]string{
		"objectClass": {"top", "organizationalUnit"},
		"ou":          {"movexa-test-" + suffix},
	})
	person := func(uid, cn string) map[string][]string {
		return map[string][]string{
			"objectClass": {"top", "person", "organizationalPerson", "inetOrgPerson"},
			"uid":         {uid},
			"cn":          {cn},
			"sn":          {uid},
			// A plaintext userPassword: slapd stores it as-is and compares it
			// on bind. Fine for a throwaway fixture and it keeps the test from
			// depending on which hash schemes this image happens to support.
			"userPassword": {testLDAPPassword},
		}
	}
	add(f.aliceDN, person(f.aliceUID, f.aliceUID))
	add(f.bobDN, person(f.bobUID, f.bobUID))
	// Two entries deliberately sharing one cn, for the ambiguity test.
	add("uid="+f.aliceUID+"-twin-a,"+f.containerDN, person(f.aliceUID+"-twin-a", f.twinsCN))
	add("uid="+f.aliceUID+"-twin-b,"+f.containerDN, person(f.aliceUID+"-twin-b", f.twinsCN))

	add("cn="+f.operatorsCN+","+f.containerDN, map[string][]string{
		"objectClass": {"top", "groupOfNames"},
		"cn":          {f.operatorsCN},
		"member":      {f.aliceDN},
	})
	add("cn="+f.unmappedCN+","+f.containerDN, map[string][]string{
		"objectClass": {"top", "groupOfNames"},
		"cn":          {f.unmappedCN},
		"member":      {f.aliceDN, f.bobDN},
	})

	return f
}

// netDialer bounds the fixture's own connection attempt so an unreachable
// directory turns into a t.Skipf quickly rather than hanging the test binary.
var netDialer = net.Dialer{Timeout: 5 * time.Second}

// authenticator builds an LDAPAuthenticator wired to this fixture, mapping
// only the "…-operators" group to the operator role.
func (f *ldapFixture) authenticator(t *testing.T, mutate func(*LDAPConfig)) *LDAPAuthenticator {
	t.Helper()
	roleMap, err := ParseRoleMap(f.operatorsCN + ":operator")
	if err != nil {
		t.Fatalf("ParseRoleMap: %v", err)
	}
	cfg := LDAPConfig{
		URL:           f.url,
		BindDN:        f.adminDN,
		BindPassword:  f.adminPW,
		BaseDN:        f.baseDN,
		UserFilter:    "(uid=%s)",
		GroupFilter:   defaultGroupFilter,
		GroupNameAttr: "cn",
		RoleMap:       roleMap,
		Timeout:       10 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a, err := NewLDAPAuthenticator(cfg)
	if err != nil {
		t.Fatalf("NewLDAPAuthenticator: %v", err)
	}
	return a
}

// ---------------------------------------------------------------------------
// Authenticate: the happy paths and the ordinary failures
// ---------------------------------------------------------------------------

func TestLDAPAuthenticate(t *testing.T) {
	f := newLDAPFixture(t)
	a := f.authenticator(t, nil)

	tests := []struct {
		name      string
		username  func() string
		password  string
		wantSub   func() string
		wantRoles []string
		wantErr   error
	}{
		{
			name:      "correct password authenticates and maps the mapped group",
			username:  func() string { return f.aliceUID },
			password:  testLDAPPassword,
			wantSub:   func() string { return f.aliceDN },
			wantRoles: []string{"operator"},
		},
		{
			name:      "a user in only unmapped groups authenticates with no roles",
			username:  func() string { return f.bobUID },
			password:  testLDAPPassword,
			wantSub:   func() string { return f.bobDN },
			wantRoles: nil,
		},
		{
			name:     "wrong password rejected",
			username: func() string { return f.aliceUID },
			password: testLDAPWrongPassword,
			wantErr:  ErrInvalidCredentials,
		},
		{
			name:     "password differing only in case rejected",
			username: func() string { return f.aliceUID },
			password: strings.ToUpper(testLDAPPassword),
			wantErr:  ErrInvalidCredentials,
		},
		{
			name:     "unknown user rejected",
			username: func() string { return "nobody-" + f.aliceUID },
			password: testLDAPPassword,
			wantErr:  ErrInvalidCredentials,
		},
		{
			name:     "whitespace-only username rejected",
			username: func() string { return "   " },
			password: testLDAPPassword,
			wantErr:  ErrInvalidCredentials,
		},
		{
			name:     "username containing a NUL rejected",
			username: func() string { return f.aliceUID + "\x00" },
			password: testLDAPPassword,
			wantErr:  ErrInvalidCredentials,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, err := a.Authenticate(context.Background(), tc.username(), tc.password)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Authenticate() error = %v, want errors.Is(..., %v)", err, tc.wantErr)
				}
				if id.Subject != "" || id.Roles != nil {
					t.Errorf("Authenticate() returned identity %+v alongside an error, want the zero value", id)
				}
				return
			}
			if err != nil {
				t.Fatalf("Authenticate() error = %v, want nil", err)
			}
			if id.Subject != tc.wantSub() {
				t.Errorf("Subject = %q, want %q", id.Subject, tc.wantSub())
			}
			if !equalStrings(id.Roles, tc.wantRoles) {
				t.Errorf("Roles = %v, want %v", id.Roles, tc.wantRoles)
			}
		})
	}
}

// TestLDAPEmptyPasswordIsRejected is the auth-bypass test, and it proves the
// bypass is real on this server rather than hypothetical: it first shows that
// the directory itself answers "DN + empty password" with *success* (RFC 4513
// §5.1.2 calls that an unauthenticated bind request, and a default OpenLDAP
// grants it), then shows Authenticate refuses to make that call.
//
// Without the guard, every username an attacker can guess or enumerate logs in
// with no password at all.
func TestLDAPEmptyPasswordIsRejected(t *testing.T) {
	f := newLDAPFixture(t)

	// Part 1: confirm the underlying hazard exists here.
	conn, err := ldap.DialURL(f.url, ldap.DialWithDialer(&netDialer))
	if err != nil {
		t.Skipf("no reachable test LDAP at %s: %v", f.url, err)
	}
	defer conn.Close()
	_, unauthErr := conn.SimpleBind(&ldap.SimpleBindRequest{
		Username:           f.aliceDN,
		Password:           "",
		AllowEmptyPassword: true,
	})
	if unauthErr == nil {
		t.Logf("confirmed: %s accepts an unauthenticated bind as %s with an empty password — "+
			"this is exactly the bypass Authenticate must not expose", f.url, f.aliceDN)
	} else {
		t.Logf("note: this directory rejected the unauthenticated bind (%v); the guard below is still "+
			"required because many servers do not", unauthErr)
	}

	// Part 2: Authenticate must reject it, and must reject it before dialing.
	a := f.authenticator(t, nil)
	for _, username := range []string{f.aliceUID, f.aliceDN, f.bobUID} {
		id, err := a.Authenticate(context.Background(), username, "")
		if !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("Authenticate(%q, \"\") error = %v, want ErrInvalidCredentials", username, err)
		}
		if id.Subject != "" {
			t.Fatalf("Authenticate(%q, \"\") returned subject %q, want none", username, id.Subject)
		}
	}

	// And the same guard holds one layer down, so a future caller that reaches
	// bindAsUser without going through Authenticate is still safe.
	if err := bindAsUser(conn, f.aliceDN, ""); err == nil {
		t.Error("bindAsUser() with an empty password returned nil, want an error")
	}
}

// ---------------------------------------------------------------------------
// Filter injection
// ---------------------------------------------------------------------------

// TestLDAPFilterInjection feeds LDAP filter metacharacters through the
// username. An unescaped `*` turns "(uid=alice)" into "(uid=*)", which matches
// every user in the tree; unbalanced parens restructure the filter entirely.
// Every one of these must fail, and in particular none may authenticate as
// alice using alice's real password.
func TestLDAPFilterInjection(t *testing.T) {
	f := newLDAPFixture(t)
	a := f.authenticator(t, nil)

	injections := []struct {
		name     string
		username string
	}{
		{name: "bare wildcard", username: "*"},
		{name: "wildcard suffix", username: f.aliceUID[:5] + "*"},
		{name: "open paren", username: "alice("},
		{name: "close paren", username: "alice)"},
		{name: "backslash", username: `alice\`},
		{name: "NUL byte", username: "alice\x00"},
		{name: "NUL truncation attempt", username: f.aliceUID + "\x00ignored"},
		{name: "filter break-out with an or clause", username: f.aliceUID + ")(|(uid=*"},
		{name: "close-and-reopen", username: "*)(uid=*"},
		{name: "always-true tautology", username: `*)(|(objectClass=*`},
		{name: "every metacharacter at once", username: `*()\` + "\x00"},
	}

	for _, tc := range injections {
		t.Run(tc.name, func(t *testing.T) {
			id, err := a.Authenticate(context.Background(), tc.username, testLDAPPassword)
			if err == nil {
				t.Fatalf("Authenticate(%q, <alice's real password>) succeeded as %q — filter injection",
					tc.username, id.Subject)
			}
			if !errors.Is(err, ErrInvalidCredentials) {
				t.Errorf("Authenticate(%q) error = %v, want ErrInvalidCredentials", tc.username, err)
			}
			if id.Subject != "" {
				t.Errorf("Authenticate(%q) leaked subject %q", tc.username, id.Subject)
			}
		})
	}
}

// TestRenderFilterEscapes checks the escaping itself, independent of any
// server: RFC 4515 requires `\ * ( )` and NUL to be hex-escaped inside a
// filter assertion value.
func TestRenderFilterEscapes(t *testing.T) {
	tests := []struct {
		name     string
		template string
		value    string
		want     string
	}{
		{name: "plain value untouched", template: "(uid=%s)", value: "alice", want: "(uid=alice)"},
		{name: "asterisk", template: "(uid=%s)", value: "*", want: `(uid=\2a)`},
		{name: "open paren", template: "(uid=%s)", value: "(", want: `(uid=\28)`},
		{name: "close paren", template: "(uid=%s)", value: ")", want: `(uid=\29)`},
		{name: "backslash", template: "(uid=%s)", value: `\`, want: `(uid=\5c)`},
		{name: "NUL", template: "(uid=%s)", value: "\x00", want: `(uid=\00)`},
		{
			name:     "break-out attempt is neutralised",
			template: "(uid=%s)",
			value:    "alice)(|(uid=*",
			want:     `(uid=alice\29\28|\28uid=\2a)`,
		},
		{
			name:     "every placeholder in a multi-%s template is substituted",
			template: defaultGroupFilter,
			value:    "cn=a,dc=b",
			want:     "(|(member=cn=a,dc=b)(uniqueMember=cn=a,dc=b)(memberUid=cn=a,dc=b))",
		},
		{
			// fmt.Sprintf would mangle this into "(uid=alice%!d(MISSING)...)";
			// ReplaceAll leaves an operator's literal % alone.
			name:     "a literal percent in the template survives",
			template: "(&(uid=%s)(description=100%done))",
			value:    "alice",
			want:     "(&(uid=alice)(description=100%done))",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := renderFilter(tc.template, tc.value); got != tc.want {
				t.Errorf("renderFilter(%q, %q) = %q, want %q", tc.template, tc.value, got, tc.want)
			}
		})
	}
}

// TestLDAPAmbiguousUsernameRefusesToGuess exercises the SizeLimit=2 decision
// in findUserDN. With a limit of 1, an over-broad operator filter returns
// whichever entry the server happens to hand over first and looks like a clean
// hit — so a login would silently authenticate against an arbitrary account.
func TestLDAPAmbiguousUsernameRefusesToGuess(t *testing.T) {
	f := newLDAPFixture(t)
	// A cn filter, and two fixture entries deliberately share one cn.
	a := f.authenticator(t, func(c *LDAPConfig) { c.UserFilter = "(cn=%s)" })

	id, err := a.Authenticate(context.Background(), f.twinsCN, testLDAPPassword)
	if err == nil {
		t.Fatalf("Authenticate() authenticated as %q despite two matching entries", id.Subject)
	}
	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("Authenticate() error = %v, want ErrInvalidCredentials", err)
	}
}

// TestLDAPGroupMappingIsOperatorControlled: a directory group only becomes a
// role when the operator mapped it, and a group whose name happens to be a
// Movexa role name is still just an unmapped external string.
func TestLDAPGroupMappingIsOperatorControlled(t *testing.T) {
	f := newLDAPFixture(t)

	tests := []struct {
		name      string
		roleMap   string
		wantRoles []string
	}{
		{name: "mapped group grants the mapped role", roleMap: f.operatorsCN + ":operator", wantRoles: []string{"operator"}},
		{name: "empty map grants nothing", roleMap: "", wantRoles: nil},
		{name: "unrelated map grants nothing", roleMap: "some-other-group:operator", wantRoles: nil},
		{
			name:      "both of alice's groups mapped",
			roleMap:   f.operatorsCN + ":operator," + f.unmappedCN + ":viewer",
			wantRoles: []string{"operator", "viewer"},
		},
		{
			name:      "group name case is ignored",
			roleMap:   strings.ToUpper(f.operatorsCN) + ":operator",
			wantRoles: []string{"operator"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			roleMap, err := ParseRoleMap(tc.roleMap)
			if err != nil {
				t.Fatalf("ParseRoleMap(%q): %v", tc.roleMap, err)
			}
			a := f.authenticator(t, func(c *LDAPConfig) { c.RoleMap = roleMap })
			id, err := a.Authenticate(context.Background(), f.aliceUID, testLDAPPassword)
			if err != nil {
				t.Fatalf("Authenticate() error = %v, want nil", err)
			}
			if !equalStrings(id.Roles, tc.wantRoles) {
				t.Errorf("Roles = %v, want %v", id.Roles, tc.wantRoles)
			}
		})
	}
}

// TestLDAPNeverLogsOrReturnsThePassword: the password must not reach the
// server's log or a returned error, on any path. A password in a log line
// survives log shipping, log aggregation and backups.
func TestLDAPNeverLogsOrReturnsThePassword(t *testing.T) {
	f := newLDAPFixture(t)
	a := f.authenticator(t, nil)

	var logged bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&logged)
	t.Cleanup(func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})

	const secret = "sup3r-s3cret-passphrase-marker"
	cases := []struct {
		name     string
		username string
		password string
	}{
		{name: "successful login", username: f.aliceUID, password: testLDAPPassword},
		{name: "wrong password", username: f.aliceUID, password: secret},
		{name: "unknown user", username: "ghost-" + f.aliceUID, password: secret},
		{name: "injection attempt", username: "*", password: secret},
		{name: "empty password", username: f.aliceUID, password: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := a.Authenticate(context.Background(), tc.username, tc.password)
			if err != nil && tc.password != "" && strings.Contains(err.Error(), tc.password) {
				t.Errorf("Authenticate() error leaks the password: %q", err)
			}
		})
	}
	if strings.Contains(logged.String(), secret) || strings.Contains(logged.String(), testLDAPPassword) {
		t.Errorf("a password reached the log:\n%s", logged.String())
	}
}

func TestLDAPUnreachableDirectoryIsUnavailableNotUnauthorized(t *testing.T) {
	// No fixture and no skip: this deliberately points at a port nothing
	// listens on, so it is meaningful even without a dev directory.
	a, err := NewLDAPAuthenticator(LDAPConfig{
		URL:        "ldap://127.0.0.1:1",
		BaseDN:     "dc=movexa,dc=dev",
		UserFilter: "(uid=%s)",
		Timeout:    2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewLDAPAuthenticator: %v", err)
	}
	_, err = a.Authenticate(context.Background(), "alice", "hunter2")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Authenticate() error = %v, want errors.Is(..., ErrUnavailable) so the caller can answer 503", err)
	}
	if IsInvalidCredentials(err) {
		t.Error("IsInvalidCredentials() reported true for a dial failure; a down directory is not a bad password")
	}
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

func TestLDAPConfigFromEnv(t *testing.T) {
	allEnv := []string{
		EnvLDAPURL, EnvLDAPBindDN, EnvLDAPBindPassword, EnvLDAPBaseDN, EnvLDAPUserFilter,
		EnvLDAPGroupBaseDN, EnvLDAPGroupFilter, EnvLDAPGroupNameAttr, EnvLDAPRoleMap,
		EnvLDAPStartTLS, EnvLDAPTimeout,
	}
	tests := []struct {
		name        string
		env         map[string]string
		wantEnabled bool
		wantErr     bool
		check       func(*testing.T, LDAPConfig)
	}{
		{name: "unset means disabled", env: map[string]string{}, wantEnabled: false},
		{
			name:        "url alone gets the documented defaults",
			env:         map[string]string{EnvLDAPURL: "ldap://dir.example.com:389"},
			wantEnabled: true,
			check: func(t *testing.T, c LDAPConfig) {
				if c.UserFilter != defaultUserFilter {
					t.Errorf("UserFilter = %q, want %q", c.UserFilter, defaultUserFilter)
				}
				if c.GroupFilter != defaultGroupFilter {
					t.Errorf("GroupFilter = %q, want %q", c.GroupFilter, defaultGroupFilter)
				}
				if c.GroupNameAttr != defaultGroupNameAttr {
					t.Errorf("GroupNameAttr = %q, want %q", c.GroupNameAttr, defaultGroupNameAttr)
				}
				if c.Timeout != defaultLDAPTimeout {
					t.Errorf("Timeout = %v, want %v", c.Timeout, defaultLDAPTimeout)
				}
			},
		},
		{
			name: "bind password accepts the env: secret reference form",
			env: map[string]string{
				EnvLDAPURL:          "ldap://dir.example.com",
				EnvLDAPBindPassword: "env:MOVEXA_TEST_LDAP_SVC_PW",
			},
			wantEnabled: true,
			check: func(t *testing.T, c LDAPConfig) {
				if c.BindPassword != "from-the-env" {
					t.Errorf("BindPassword = %q, want the resolved reference", c.BindPassword)
				}
			},
		},
		{
			name: "unresolvable secret reference is an error",
			env: map[string]string{
				EnvLDAPURL:          "ldap://dir.example.com",
				EnvLDAPBindPassword: "env:MOVEXA_TEST_LDAP_ABSENT_PW",
			},
			wantEnabled: true,
			wantErr:     true,
		},
		{
			name: "a role map targeting admin is an error",
			env: map[string]string{
				EnvLDAPURL:     "ldap://dir.example.com",
				EnvLDAPRoleMap: "corp-admins:admin",
			},
			wantEnabled: true,
			wantErr:     true,
		},
		{
			name: "overrides honoured",
			env: map[string]string{
				EnvLDAPURL:           "ldaps://dir.example.com:636",
				EnvLDAPUserFilter:    "(sAMAccountName=%s)",
				EnvLDAPGroupNameAttr: "sAMAccountName",
				EnvLDAPStartTLS:      "true",
				EnvLDAPTimeout:       "3s",
			},
			wantEnabled: true,
			check: func(t *testing.T, c LDAPConfig) {
				if c.UserFilter != "(sAMAccountName=%s)" {
					t.Errorf("UserFilter = %q", c.UserFilter)
				}
				if !c.StartTLS {
					t.Error("StartTLS = false, want true")
				}
				if c.Timeout != 3*time.Second {
					t.Errorf("Timeout = %v", c.Timeout)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range allEnv {
				t.Setenv(name, "")
			}
			t.Setenv("MOVEXA_TEST_LDAP_SVC_PW", "from-the-env")
			for name, val := range tc.env {
				t.Setenv(name, val)
			}
			cfg, enabled, err := LDAPConfigFromEnv()
			if enabled != tc.wantEnabled {
				t.Errorf("enabled = %v, want %v", enabled, tc.wantEnabled)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t, cfg)
			}
		})
	}
}

func TestNewLDAPAuthenticatorRejectsBadConfig(t *testing.T) {
	valid := LDAPConfig{URL: "ldap://dir.example.com", BaseDN: "dc=movexa,dc=dev"}
	tests := []struct {
		name   string
		mutate func(*LDAPConfig)
	}{
		{name: "no url", mutate: func(c *LDAPConfig) { c.URL = "" }},
		{name: "non-ldap scheme", mutate: func(c *LDAPConfig) { c.URL = "https://dir.example.com" }},
		{name: "no host", mutate: func(c *LDAPConfig) { c.URL = "ldap://" }},
		{name: "no base dn", mutate: func(c *LDAPConfig) { c.BaseDN = "" }},
		{
			name:   "user filter without a placeholder",
			mutate: func(c *LDAPConfig) { c.UserFilter = "(uid=alice)" },
		},
		{
			name:   "group filter without a placeholder",
			mutate: func(c *LDAPConfig) { c.GroupFilter = "(objectClass=groupOfNames)" },
		},
		{
			// A bind DN with no password is an RFC 4513 unauthenticated bind:
			// it would "succeed" and then every search would run with
			// anonymous rights, which usually means finding nothing and
			// reporting "no such user" for every login.
			name:   "bind dn without a password",
			mutate: func(c *LDAPConfig) { c.BindDN = "cn=svc,dc=movexa,dc=dev" },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := NewLDAPAuthenticator(cfg); err == nil {
				t.Fatal("NewLDAPAuthenticator() = nil error, want an error")
			}
		})
	}
	if _, err := NewLDAPAuthenticator(valid); err != nil {
		t.Fatalf("NewLDAPAuthenticator(valid) error = %v, want nil", err)
	}
}
