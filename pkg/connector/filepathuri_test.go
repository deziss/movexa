package connector

import "testing"

// TestParseURIFileForms pins down what every spelling of a local endpoint means.
// These cases run on every platform on purpose: filePath and normalizeFileURI are
// pure string handling, so a Windows path parses the same way in a Linux CI job
// as on the operator's laptop, and the assertions must not be build-tagged.
func TestParseURIFileForms(t *testing.T) {
	cases := []struct {
		name     string
		uri      string
		wantPath string
		wantErr  bool
	}{
		{name: "POSIX canonical", uri: "file:///srv/data", wantPath: "/srv/data"},
		{name: "POSIX with parent dir", uri: "file:///var/log/app", wantPath: "/var/log/app"},
		{name: "percent-decoded space", uri: "file:///tmp/a%20b", wantPath: "/tmp/a b"},
		{name: "root only", uri: "file:///", wantPath: "/"},

		// RFC 8089's drive-letter form.
		{name: "drive slash form", uri: "file:///C:/data", wantPath: "C:/data"},
		{name: "drive lower-case", uri: "file:///c:/data/x", wantPath: "c:/data/x"},

		// What `"file://" + path` and `--source C:\data` actually produce.
		{name: "drive backslash no third slash", uri: `file://C:\data`, wantPath: `C:\data`},
		{name: "drive slash no third slash", uri: "file://C:/data", wantPath: "C:/data"},
		{name: "drive lower-case no third slash", uri: `file://d:\backup`, wantPath: `d:\backup`},
		{name: "upper-case scheme", uri: `FILE://C:\data`, wantPath: `C:\data`},
		{name: "drive with space", uri: "file:///C:/dir with space/x", wantPath: "C:/dir with space/x"},

		// A UNC root survives the round trip once movexatypes has prefixed it.
		{name: "unc root", uri: `file:///\\nas\share\data`, wantPath: `\\nas\share\data`},

		// A host-shaped first component stays an error: guessing a local path
		// here would silently retarget the transfer.
		{name: "named host", uri: "file://somehost/tmp/x", wantErr: true},
		{name: "relative path", uri: "file://./sub", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := ParseURI(tc.uri)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseURI(%q): expected error, got %+v", tc.uri, ep)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseURI(%q): unexpected error: %v", tc.uri, err)
			}
			if ep.Scheme != "file" {
				t.Errorf("Scheme = %q, want %q", ep.Scheme, "file")
			}
			if ep.Host != "" {
				t.Errorf("Host = %q, want empty", ep.Host)
			}
			if ep.Path != tc.wantPath {
				t.Errorf("Path = %q, want %q", ep.Path, tc.wantPath)
			}
		})
	}
}

// TestNormalizeFileURIOnlyTouchesFileDriveForms guards the one thing that makes
// this function safe to call on every incoming URI: anything that is not a
// file: scheme with a drive-letter authority must come back byte-identical,
// because for s3:// or sftp:// the authority is a real host.
func TestNormalizeFileURIOnlyTouchesFileDriveForms(t *testing.T) {
	for _, unchanged := range []string{
		"s3://bucket/key?endpoint=http://minio:9000",
		"sftp://nas.lan:22/volume1/photos",
		"file:///srv/data",
		"file:///tmp/a%20b",
		"file://somehost/tmp/x",
		"file:///C:/data",
		"file://",
		"",
		"nonsense",
	} {
		if got := normalizeFileURI(unchanged); got != unchanged {
			t.Errorf("normalizeFileURI(%q) = %q, want unchanged", unchanged, got)
		}
	}

	for raw, want := range map[string]string{
		`file://C:\data`:   `file:///C:\data`,
		`file://C:/data`:   `file:///C:/data`,
		`FILE://z:\x`:      `FILE:///z:\x`,     // scheme case preserved; it is url.Parse's job to fold it
		`file://ab\c\d`:    `file://ab\c\d`,    // "ab" is not a drive letter: left alone
		`http://C:\data`:   `http://C:\data`,   // non-file scheme: left alone
		`file:C:\data`:     `file:C:\data`,     // no "//" authority: left alone
		`file://nas/share`: `file://nas/share`, // host-shaped: left alone
	} {
		if got := normalizeFileURI(raw); got != want {
			t.Errorf("normalizeFileURI(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestIsDrivePrefix(t *testing.T) {
	for _, s := range []string{"C:", "z:", "C:\\x", "D:/y"} {
		if !isDrivePrefix(s) {
			t.Errorf("isDrivePrefix(%q) = false, want true", s)
		}
	}
	for _, s := range []string{"", ":", "1:", "C", "c", "ab:", "::", "./"} {
		if isDrivePrefix(s) {
			t.Errorf("isDrivePrefix(%q) = true, want false", s)
		}
	}
}
