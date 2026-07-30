import type { Metadata } from "next";
import { RunView } from "@/components/runs/run-view";

export const metadata: Metadata = {
  title: "Run detail",
};

// Next.js 16 requires dynamic route `params` to be read asynchronously (the
// old synchronous-compat shim was removed in v16, not just deprecated).
export default async function Page({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <RunView runId={id} />;
}
