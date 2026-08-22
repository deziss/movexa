import type { Metadata, Viewport } from "next";
import { Chakra_Petch, JetBrains_Mono, Manrope } from "next/font/google";
import "./globals.css";
import { Providers } from "@/components/providers";
import { AppSidebar } from "@/components/app-sidebar";
import { BreadcrumbBar } from "@/components/breadcrumb-bar";
import { SidebarInset, SidebarProvider } from "@/components/ui/sidebar";

// Typographic identity: an angular technical display face for headings and
// data labels (evoking a control-room readout, not a marketing sans), a
// warm humanist body face for anything meant to be read at length, and a
// monospace for anything that's actually data — IDs, byte counts, transport
// names, glob patterns. Deliberately not Geist/Inter/Roboto/Arial: this is
// the one visual decision that most determines whether the app reads as
// "generated" or "designed."
const chakraPetch = Chakra_Petch({
  variable: "--font-display",
  subsets: ["latin"],
  weight: ["500", "600", "700"],
});

const manrope = Manrope({
  variable: "--font-body",
  subsets: ["latin"],
});

const jetbrainsMono = JetBrains_Mono({
  variable: "--font-data",
  subsets: ["latin"],
});

export const metadata: Metadata = {
  title: {
    default: "Movexa",
    template: "%s · Movexa",
  },
  description:
    "Movexa — the migration orchestrator: plan, transfer, verify, and resume data moves across files, cloud, containers, VMs, and databases.",
};

export const viewport: Viewport = {
  themeColor: [
    { media: "(prefers-color-scheme: light)", color: "oklch(0.99 0.002 264)" },
    { media: "(prefers-color-scheme: dark)", color: "oklch(0.13 0.006 264)" },
  ],
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    // suppressHydrationWarning is required by next-themes: it sets the
    // `class`/`style` attribute on <html> via an inline script that runs
    // before hydration, which would otherwise trigger a (harmless, expected)
    // hydration mismatch warning. See node_modules/next/dist/docs guide on
    // preventing flash-before-hydration for the general pattern.
    <html
      lang="en"
      className={`${chakraPetch.variable} ${manrope.variable} ${jetbrainsMono.variable} h-full antialiased`}
      suppressHydrationWarning
    >
      <body className="bg-grid min-h-full bg-background text-foreground">
        <Providers>
          <SidebarProvider>
            <AppSidebar />
            <SidebarInset>
              <BreadcrumbBar />
              <main className="relative mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6 lg:px-8">
                {children}
              </main>
            </SidebarInset>
          </SidebarProvider>
        </Providers>
      </body>
    </html>
  );
}
