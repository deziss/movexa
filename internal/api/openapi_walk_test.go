package api

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Source-level inventory of the routes this package registers.
//
// net/http.ServeMux has no Walk (chi does, and this package does not use chi —
// see server.go's package doc for why), so the router cannot be enumerated at
// runtime. Parsing router.go is the honest alternative, and it is done with
// go/ast rather than a regex for a reason that is concrete rather than
// stylistic: router.go registers some patterns as bare string literals
// ("GET /healthz") and some as named constants declared in other files
// (loginPath in handlers_auth.go, the three SAML paths in handlers_saml.go). A
// regex would have to special-case exactly that, and would silently drop a
// route the first time someone wrote a registration it did not anticipate —
// the worst possible failure for the one test whose job is not to miss routes.

// routeReg is one mux registration: the pattern as the router states it, and
// how it is guarded. Authed means the router wrapped the handler in Auth (via
// either helper); Mutating means it wrapped it in the RequireRole("operator")
// one specifically.
type routeReg struct {
	Pattern  string
	Authed   bool
	Mutating bool
}

// routerRegistrations parses this package's non-test sources and returns every
// pattern registered on an http.NewServeMux() value, with whether the handler
// expression mentions the protected/mutating wrappers.
func routerRegistrations(t *testing.T) []routeReg {
	t.Helper()

	dir := "."
	if _, err := os.Stat(filepath.Join(dir, "router.go")); err != nil {
		t.Fatalf("router.go not found from the test's working directory (%s): %v", dir, err)
	}

	fset := token.NewFileSet()
	//nolint:staticcheck // SA1019: ParseDir is deprecated in favour of go/packages, which this does not need — the drift test inspects one untagged file (router.go) for mux.HandleFunc literals, so build-tag/package resolution is beside the point and x/tools would be a dependency bought purely to satisfy a linter.
	pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatalf("parse package %s: %v", dir, err)
	}
	if len(pkgs) != 1 {
		t.Fatalf("expected exactly one package in %s, got %d", dir, len(pkgs))
	}
	var files []*ast.File
	for _, pkg := range pkgs {
		for _, f := range pkg.Files {
			files = append(files, f)
		}
	}

	// Pass 1: package-level string constants, so mux.Handle(samlACSPath, ...)
	// resolves to the path it actually registers. Both `const` and `var` are
	// collected — the SAML paths are consts, and a future registration might
	// reasonably use a var.
	consts := map[string]string{}
	for _, f := range files {
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || (gd.Tok != token.CONST && gd.Tok != token.VAR) {
				continue
			}
			for _, spec := range gd.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok || len(vs.Values) != 1 || len(vs.Names) != 1 {
					continue
				}
				if lit, ok := vs.Values[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					if v, err := strconv.Unquote(lit.Value); err == nil {
						consts[vs.Names[0].Name] = v
					}
				}
			}
		}
	}

	// Pass 2: registrations, tracked per mux variable so a helper that built a
	// second mux would still be inventoried rather than missed by name.
	muxNames := map[string]bool{}
	var regs []routeReg
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				if len(x.Rhs) != 1 || len(x.Lhs) != 1 {
					return true
				}
				call, ok := x.Rhs[0].(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "NewServeMux" {
					return true
				}
				if id, ok := x.Lhs[0].(*ast.Ident); ok {
					muxNames[id.Name] = true
				}
			case *ast.CallExpr:
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				recv, ok := sel.X.(*ast.Ident)
				if !ok || !muxNames[recv.Name] {
					return true
				}
				if sel.Sel.Name != "Handle" && sel.Sel.Name != "HandleFunc" {
					return true
				}
				if len(x.Args) < 2 {
					t.Fatalf("%s.%s at %s: expected a pattern and a handler", recv.Name, sel.Sel.Name,
						fset.Position(x.Pos()))
				}
				pat, ok := resolvePatternExpr(x.Args[0], consts)
				if !ok {
					// Fatal, not Error: an inventory that quietly omits a route it
					// could not parse makes every drift assertion below vacuously
					// true, which is worse than having no test.
					t.Fatalf("%s.%s at %s: pattern is neither a string literal nor a package-level string constant — teach this parser rather than letting the OpenAPI drift test pass by omission",
						recv.Name, sel.Sel.Name, fset.Position(x.Args[0].Pos()))
				}
				authed := false
				mutating := false
				ast.Inspect(x.Args[1], func(inner ast.Node) bool {
					if id, ok := inner.(*ast.Ident); ok {
						switch id.Name {
						case "protected":
							authed = true
						case "mutating":
							authed = true
							mutating = true
						}
					}
					return true
				})
				regs = append(regs, routeReg{Pattern: pat, Authed: authed, Mutating: mutating})
			}
			return true
		})
	}

	if len(regs) == 0 {
		t.Fatal("found no mux registrations — this parser is broken, not the router")
	}
	return regs
}

// resolvePatternExpr reduces a pattern argument to its string value.
func resolvePatternExpr(e ast.Expr, consts map[string]string) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return "", false
		}
		v, err := strconv.Unquote(x.Value)
		return v, err == nil
	case *ast.Ident:
		v, ok := consts[x.Name]
		return v, ok
	case *ast.ParenExpr:
		return resolvePatternExpr(x.X, consts)
	default:
		return "", false
	}
}

// splitPattern separates a Go 1.22+ ServeMux pattern into method and path. A
// method-less pattern cannot be expressed as exactly one OpenAPI operation, so
// it is surfaced rather than guessed at.
func splitPattern(pat string) (method, path string, ok bool) {
	i := strings.IndexByte(pat, ' ')
	if i < 0 {
		return "", pat, false
	}
	return pat[:i], pat[i+1:], true
}

// patternToTemplate converts a ServeMux path pattern to an OpenAPI path
// template. The two already agree on `{name}`; they genuinely diverge only for
// ServeMux's `{rest...}` catch-all, which this API does not use. Rather than
// invent a mapping for it, that case is reported so the choice is made
// deliberately.
func patternToTemplate(t *testing.T, path string) string {
	t.Helper()
	if strings.Contains(path, "...") {
		t.Errorf("path pattern %q uses a ServeMux catch-all, which has no unambiguous OpenAPI template — document it deliberately and teach this function", path)
	}
	return path
}

func isHTTPMethod(s string) bool {
	switch strings.ToLower(s) {
	case "get", "put", "post", "delete", "patch", "head", "options", "trace":
		return true
	}
	return false
}
