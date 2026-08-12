"use client";

import { useState } from "react";
import { Sparkles, ArrowRight, CheckCircle2, AlertTriangle, Cpu, Network, Zap } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Label } from "@/components/ui/label";

export function AdviseView() {
  const [srcUri, setSrcUri] = useState("s3://bucket-name/backup.tar.gz");
  const [dstUri, setDstUri] = useState("postgres://admin:secret@db.internal:5432/analytics");
  const [isAnalyzing, setIsAnalyzing] = useState(false);
  const [advice, setAdvice] = useState<any>(null);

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
    <div className="space-y-6 max-w-5xl">
      <div>
        <h1 className="text-2xl font-bold tracking-tight flex items-center gap-2">
          <Sparkles className="size-6 text-primary" /> AI Migration Advisor
        </h1>
        <p className="text-sm text-muted-foreground">
          Heuristic & intelligence engine analyzing source/dest capabilities, network profile, and optimal chunking settings.
        </p>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base font-medium">Migration Topology Input</CardTitle>
          <CardDescription>Enter your source and target URIs to generate an optimization plan</CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <div className="space-y-2">
              <Label htmlFor="src-uri">Source URI</Label>
              <Input
                id="src-uri"
                placeholder="e.g. s3://bucket/data.tar.gz"
                value={srcUri}
                onChange={(e) => setSrcUri(e.target.value)}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="dst-uri">Destination URI</Label>
              <Input
                id="dst-uri"
                placeholder="e.g. postgres://user:pass@host/db"
                value={dstUri}
                onChange={(e) => setDstUri(e.target.value)}
              />
            </div>
          </div>
          <Button onClick={handleAnalyze} disabled={isAnalyzing} className="w-full sm:w-auto">
            {isAnalyzing ? "Analyzing Capabilities..." : "Generate Migration Advice"}
          </Button>
        </CardContent>
      </Card>

      {advice && (
        <div className="space-y-4 animate-in fade-in slide-in-from-bottom-2 duration-300">
          <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
            <Card>
              <CardHeader className="pb-2">
                <CardDescription className="flex items-center gap-1.5 text-xs font-medium">
                  <Zap className="size-4 text-amber-500" /> Optimal Transport
                </CardDescription>
                <CardTitle className="text-xl capitalize font-mono text-primary">{advice.transport}</CardTitle>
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
                <CardTitle className="text-xl font-mono">{advice.concurrency} Workers</CardTitle>
              </CardHeader>
              <CardContent>
                <p className="text-xs text-muted-foreground">Chunk Size: <span className="font-mono text-foreground">{advice.chunkSize}</span></p>
              </CardContent>
            </Card>

            <Card>
              <CardHeader className="pb-2">
                <CardDescription className="flex items-center gap-1.5 text-xs font-medium">
                  <Network className="size-4 text-emerald-500" /> Topology Matched
                </CardDescription>
                <CardTitle className="text-xl font-mono uppercase">{advice.srcScheme} &rarr; {advice.dstScheme}</CardTitle>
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
              {advice.notes.map((note: string, idx: number) => (
                <div key={idx} className="flex items-start gap-2.5 rounded-md border p-3 text-xs bg-muted/30">
                  <CheckCircle2 className="size-4 text-emerald-500 shrink-0 mt-0.5" />
                  <span>{note}</span>
                </div>
              ))}
            </CardContent>
          </Card>
        </div>
      )}
    </div>
  );
}
