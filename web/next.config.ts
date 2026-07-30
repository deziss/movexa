import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // TypeScript 7 (native Go port) no longer exposes the classic compiler
  // Program API that Next's type-checker used. This flag switches Next to
  // drive typechecking via the TS7 CLI binary instead. Required as of
  // typescript@7.x + next@16.x — see error thrown by `next build` without it.
  experimental: {
    useTypeScriptCli: true,
  },
};

export default nextConfig;
