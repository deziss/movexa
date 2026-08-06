package cli

import "testing"

// The fixture below is byte-for-byte the format rclone's own
// fs/config/authorize.go (Authorize) prints on success — see auth.go's
// doc comment for the exact source line — not an approximation.
func TestExtractRcloneAuthorizeTokenParsesRealFormat(t *testing.T) {
	output := "2026/08/06 15:43:38 NOTICE: Please go to the following link: http://127.0.0.1:53682/auth?state=abc\n" +
		"2026/08/06 15:43:38 NOTICE: Log in and authorize rclone for access\n" +
		"2026/08/06 15:43:41 NOTICE: Waiting for code...\n" +
		"Paste the following into your remote machine --->\n" +
		`{"access_token":"ya29.a0Af","token_type":"Bearer","refresh_token":"1//0g","expiry":"2026-08-06T16:43:41.000Z"}` + "\n" +
		"<---End paste\n"

	got, err := extractRcloneAuthorizeToken(output)
	if err != nil {
		t.Fatalf("extractRcloneAuthorizeToken: %v", err)
	}
	want := `{"access_token":"ya29.a0Af","token_type":"Bearer","refresh_token":"1//0g","expiry":"2026-08-06T16:43:41.000Z"}`
	if got != want {
		t.Fatalf("token = %q, want %q", got, want)
	}
}

func TestExtractRcloneAuthorizeTokenRejectsMissingMarkers(t *testing.T) {
	if _, err := extractRcloneAuthorizeToken("some unrelated output\n"); err == nil {
		t.Fatal("expected an error when the paste markers are absent, got none")
	}
}

func TestExtractRcloneAuthorizeTokenRejectsInvalidJSON(t *testing.T) {
	output := "Paste the following into your remote machine --->\n" +
		"not valid json\n" +
		"<---End paste\n"
	if _, err := extractRcloneAuthorizeToken(output); err == nil {
		t.Fatal("expected an error for non-JSON content between markers, got none")
	}
}
