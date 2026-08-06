-- oauth_token holds Movexa-managed, live-refreshing OAuth credential state
-- (access token, refresh token, expiry) for OAuth-based cloud connectors
-- (Google Drive, Dropbox, OneDrive) — kept separate from config (non-secret
-- params) and secret_ref (a reference to an externally-held secret like an
-- OAuth app's client_secret) because it is neither: it's live state this
-- process itself writes back on every token refresh (see
-- connectors/rclonefs.NewMapper's Setter chaining), not a value the user
-- configures once and Movexa only ever reads.
ALTER TABLE connector_config ADD COLUMN oauth_token JSONB;
