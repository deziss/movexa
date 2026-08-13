import type { Metadata } from "next";
import { RemotesView } from "@/components/remotes/remotes-view";

export const metadata: Metadata = {
  title: "Saved Remotes & Credentials",
};

export default function Page() {
  return <RemotesView />;
}
