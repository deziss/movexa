import type { NextConfig } from "next";

// movexad has no CORS middleware — the browser can only talk to the origin
// serving this app. In dev, `pnpm dev` runs on a different port than
// movexad, so /api/v1/* is proxied server-side (same-origin from the
// browser's view) instead of the browser calling MOVEXA_API_URL directly.
const nextConfig: NextConfig = {
  // TypeScript 7 (native Go port) no longer exposes the classic compiler
  // Program API that Next's type-checker used. This flag switches Next to
  // drive typechecking via the TS7 CLI binary instead. Required as of
  // typescript@7.x + next@16.x — see error thrown by `next build` without it.
  output: "standalone",
  experimental: {
    useTypeScriptCli: true,
  },
  async rewrites() {
    const apiOrigin = process.env.MOVEXA_API_PROXY_ORIGIN || "http://movexad:8080";
    return [{ source: "/api/v1/:path*", destination: `${apiOrigin}/api/v1/:path*` }];
  },
};

export default nextConfig;
