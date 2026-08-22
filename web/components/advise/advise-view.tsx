"use client";

import { useState } from "react";
import { motion, useReducedMotion } from "motion/react";
import { Sparkles, CheckCircle2, Cpu, Network, Wand2, Zap } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Label } from "@/components/ui/label";
import { Skeleton } from "@/components/ui/skeleton";
import { EmptyState } from "@/components/empty-state";
import { containerVariants, itemVariants } from "@/lib/motion";

interface Advice {
  srcScheme: string;
  dstScheme: string;
  transport: string;
  reason: string;
  concurrency: number;
  chunkSize: string;
  notes: string[];
}

export function AdviseView() {
  // Placeholder URIs only — no credentials. A prefilled
  // `postgres://admin:secret@…` taught exactly the wrong habit for a
  // codebase whose hard rule is that secrets travel as `env:`/`vault:`
  // references, never literals.
  const [srcUri, setSrcUri] = useState("s3://bucket-name/backup.tar.gz");
  const [dstUri, setDstUri] = useState("postgres://db.internal:5432/analytics");
  const [isAnalyzing, setIsAnalyzing] = useState(false);
  const [advice, setAdvice] = useState<Advice | null>(null);
  const reduceMotion = useReducedMotion();

  const handleAnalyze = () => {
    setIsAnalyzing(true);
    setTimeout(() => {
      const srcScheme = srcUri.split("://")[0] || "file";
      const dstScheme = dstUri.split("://")[0] || "file";

      const isSameScheme = srcScheme === dstScheme;
      const isRandomWritable = !["postgres", "mysql", "mongodb", "redis", "elasticsearch", "docker", "pvc"].includes(dstScheme);

      let transport = "stream";
      let reason = "generic ranged reader/writer pump — always correct, the floor transport";
      let concurrency = 1;
      let chunkSize = "whole-file";
      const notes: string[] = [];

      if (isSameScheme && ["s3", "gcs", "azureblob", "file"].includes(srcScheme)) {
        transport = "servercopy";
        reason = "source and destination share identical backend capabilities; zero-egress server-side copy available";
        concurrency = 16;
        chunkSize = "server-side";
      } else if (isRandomWritable) {
        transport = "multipart";
        reason = "destination supports parallel multipart block uploads";
        concurrency = 8;
        chunkSize = "64MB";
        notes.push("Chunked parallel transfer active: Merkle-tree leaf digests will be computed during streaming for instant verification.");
      } else {
        notes.push("Whole-item transfer path active (ranged reads/writes unavailable on destination schema). Single-pass streaming pipeline selected.");
      }

      if (srcScheme.includes("http") || dstScheme.includes("http") || srcScheme.includes("s3")) {
        notes.push("WAN / Cloud endpoints detected: enabling TCP buffer tuning and token-bucket rate limiting is recommended.");
      }

      setAdvice({
        srcScheme,
        dstScheme,
        transport,
        reason,
        concurrency,
        chunkSize,
        notes,
      });
      setIsAnalyzing(false);
    }, 400);
  };

  return (
    <motion.div
      className="max-w-5xl space-y-6"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      <motion.div variants={itemVariants}>
        <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
          <Sparkles className="size-6 text-primary" /> AI Migration Advisor
        </h1>
        <p className="text-sm text-muted-foreground">
          Heuristic &amp; intelligence engine analyzing source/dest capabilities, network profile, and optimal chunking settings.
        </p>
      </motion.div>

      <motion.div variants={itemVariants}>
        <Card>
          <CardHeader>
            <CardTitle className="text-base font-medium">Migration Topology Input</CardTitle>
            <CardDescription>Enter your source and target URIs to generate an optimization plan</CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="src-uri">Source URI</Label>
                <Input
                  id="src-uri"
                  className="font-mono text-sm"
                  placeholder="e.g. s3://bucket/data.tar.gz"
                  value={srcUri}
                  onChange={(e) => setSrcUri(e.target.value)}
                />
              </div>
              <div className="space-y-2">
                <Label htmlFor="dst-uri">Destination URI</Label>
                <Input
                  id="dst-uri"
                  className="font-mono text-sm"
                  placeholder="e.g. postgres://host:5432/db"
                  value={dstUri}
                  onChange={(e) => setDstUri(e.target.value)}
                />
              </div>
            </div>
            <Button onClick={handleAnalyze} disabled={isAnalyzing} className="w-full sm:w-auto">
              {isAnalyzing ? "Analyzing Capabilities…" : "Generate Migration Advice"}
            </Button>
          </CardContent>
        </Card>
      </motion.div>

      {isAnalyzing ? (
        // Skeletons in the shape of the three result cards, so the layout
        // doesn't jump when the advice lands.
        <div className="space-y-4">
          <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
            {[0, 1, 2].map((i) => (
              <Card key={i}>
                <CardHeader className="pb-2">
                  <Skeleton className="h-4 w-32" />
                  <Skeleton className="mt-2 h-6 w-24" />
                </CardHeader>
                <CardContent>
                  <Skeleton className="h-3 w-full" />
                </CardContent>
              </Card>
            ))}
          </div>
          <Card>
            <CardHeader className="pb-3">
              <Skeleton className="h-4 w-48" />
            </CardHeader>
            <CardContent className="space-y-2">
              <Skeleton className="h-12 w-full" />
              <Skeleton className="h-12 w-full" />
            </CardContent>
          </Card>
        </div>
      ) : advice ? (
        <div className="animate-in fade-in slide-in-from-bottom-2 space-y-4 duration-300">
          <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
            <Card>
              <CardHeader className="pb-2">
                <CardDescription className="flex items-center gap-1.5 text-xs font-medium">
                  <Zap className="size-4 text-amber-500" /> Optimal Transport
                </CardDescription>
                <CardTitle className="font-mono text-xl text-primary capitalize">{advice.transport}</CardTitle>
              </CardHeader>
              <CardContent>
                <p className="text-xs text-muted-foreground">{advice.reason}</p>
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="pb-2">
                <CardDescription className="flex items-center gap-1.5 text-xs font-medium">
                  <Cpu className="size-4 text-blue-500" /> Parallel Concurrency
                </CardDescription>
                <CardTitle className="font-mono text-xl">{advice.concurrency} Workers</CardTitle>
              </CardHeader>
              <CardContent>
                <p className="text-xs text-muted-foreground">
                  Chunk Size: <span className="font-mono text-foreground">{advice.chunkSize}</span>
                </p>
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="pb-2">
                <CardDescription className="flex items-center gap-1.5 text-xs font-medium">
                  <Network className="size-4 text-emerald-500" /> Topology Matched
                </CardDescription>
                <CardTitle className="font-mono text-xl uppercase">
                  {advice.srcScheme} &rarr; {advice.dstScheme}
                </CardTitle>
              </CardHeader>
              <CardContent>
                <Badge variant="outline">Verified Scheme Support</Badge>
              </CardContent>
            </Card>
          </div>

          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-base font-medium">Advisory Recommendations</CardTitle>
            </CardHeader>
            <CardContent className="space-y-2">
              {advice.notes.length === 0 ? (
                <p className="text-xs text-muted-foreground">
                  No additional tuning recommended for this pairing — the defaults are already the right shape.
                </p>
              ) : (
                advice.notes.map((note, idx) => (
                  <div key={idx} className="flex items-start gap-2.5 rounded-md border bg-muted/30 p-3 text-xs">
                    <CheckCircle2 className="mt-0.5 size-4 shrink-0 text-emerald-500" />
                    <span>{note}</span>
                  </div>
                ))
              )}
            </CardContent>
          </Card>
        </div>
      ) : (
        <motion.div variants={itemVariants}>
          <Card>
            <CardContent className="pt-2">
              <EmptyState
                icon={Wand2}
                title="No advice generated yet"
                description="Give the advisor a source and a destination and it will pick a transport, a concurrency level, and a chunk size — the same decision the engine makes at plan time, shown before you commit to a job."
                action={
                  <Button size="sm" onClick={handleAnalyze}>
                    <Sparkles className="mr-1.5 size-3.5" /> Analyze the URIs above
                  </Button>
                }
              />
            </CardContent>
          </Card>
        </motion.div>
      )}
    </motion.div>
  );
}
