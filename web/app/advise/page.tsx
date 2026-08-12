import type { Metadata } from "next";
import { AdviseView } from "@/components/advise/advise-view";

export const metadata: Metadata = {
  title: "AI Migration Advisor",
};

export default function Page() {
  return <AdviseView />;
}
