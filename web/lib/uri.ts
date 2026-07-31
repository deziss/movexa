/**
 * Client-side connector-URI path manipulation for EndpointBrowser's
 * breadcrumb navigation and click-to-drill-in. The WHATWG `URL` parser
 * handles `scheme://authority/path?query` generically for any scheme
 * written in that form (file://, s3://, sftp:// all qualify), so this needs
 * no scheme-specific branching — the same trick pkg/connector's own
 * ParseURI relies on server-side (see endpoint.go), just without Go's
 * s3-specific "strip the leading slash" bookkeeping: round-tripping a
 * leading "/" through the server is harmless, since ParseURI strips it
 * again on the way back in.
 */

/** Appends one path segment (e.g. a Discover result's relative `key`) to uri's path, preserving query/host. */
export function appendPathSegment(uri: string, segment: string): string {
  const u = new URL(uri);
  const base = u.pathname.replace(/\/+$/, "");
  u.pathname = `${base}/${segment}`;
  return u.toString();
}

export type Crumb = { label: string; uri: string };

/** Breadcrumb trail for uri: [{scheme+host root}, ...path segments]. */
export function breadcrumbsFor(uri: string): Crumb[] {
  let u: URL;
  try {
    u = new URL(uri);
  } catch {
    return [];
  }
  const segments = u.pathname.split("/").filter(Boolean);
  const rootLabel = u.host || (u.protocol === "file:" ? "/" : u.protocol.replace(":", ""));

  const rootUrl = new URL(uri);
  rootUrl.pathname = u.protocol === "file:" ? "/" : "";
  const crumbs: Crumb[] = [{ label: rootLabel, uri: rootUrl.toString() }];

  let acc = "";
  for (const seg of segments) {
    acc += `/${seg}`;
    const segUrl = new URL(uri);
    segUrl.pathname = acc;
    crumbs.push({ label: seg, uri: segUrl.toString() });
  }
  return crumbs;
}
