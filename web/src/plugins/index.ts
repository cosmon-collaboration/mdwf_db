import type { ComponentType } from "react";
import { AIDiagnosis } from "../views/AIDiagnosis";
import { Benchmarks } from "../views/Benchmarks";
import { Jobs } from "../views/Jobs";
import { Overview } from "../views/Overview";
import { PublishPreview } from "../views/PublishPreview";

export interface WorkbenchTabPlugin {
  id: string;
  label: string;
  subtitle: string;
  badge?: string;
  component: ComponentType;
}

/**
 * Static modular tab registry for the Spin Web Workbench.
 * Slices 1-3 extend this registry with Jobs, Benchmarks, AI Diagnosis,
 * and Publish Preview views without changing the application shell.
 */
export const workbenchPlugins: WorkbenchTabPlugin[] = [
  {
    id: "overview",
    label: "Overview",
    subtitle: "Dual-site IRI v2 health & allocations",
    badge: "IRI v2",
    component: Overview,
  },
  {
    id: "jobs",
    label: "Jobs & IRI",
    subtitle: "Plan, Approve & Orchestrate",
    badge: "HITL",
    component: Jobs,
  },
  {
    id: "benchmarks",
    label: "Benchmarks",
    subtitle: "Cross-facility GFLOP/s & defaults",
    badge: "USQCD",
    component: Benchmarks,
  },
  {
    id: "ai-diagnosis",
    label: "AI Diagnosis",
    subtitle: "Log diagnosis, validation & telemetry",
    badge: "MCP",
    component: AIDiagnosis,
  },
  {
    id: "publish",
    label: "Publish Preview",
    subtitle: "Private-to-AmSC / ILDG 2.0",
    badge: "AmSC",
    component: PublishPreview,
  },
];

export function resolveWorkbenchPlugin(
  pluginId: string | undefined,
): WorkbenchTabPlugin {
  const matched = workbenchPlugins.find((plugin) => plugin.id === pluginId);
  if (matched) {
    return matched;
  }
  const fallback = workbenchPlugins[0];
  if (!fallback) {
    throw new Error("No workbench tab plugins are registered.");
  }
  return fallback;
}
