import type { Metadata } from "next";
import { EndpointBrowser } from "@/components/endpoints/endpoint-browser";

export const metadata: Metadata = {
  title: "Endpoints",
};

export default function Page() {
  return <EndpointBrowser />;
}
