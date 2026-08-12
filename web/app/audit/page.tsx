import type { Metadata } from "next";
import { AuditView } from "@/components/audit/audit-view";

export const metadata: Metadata = {
  title: "Audit Logs",
};

export default function Page() {
  return <AuditView />;
}
