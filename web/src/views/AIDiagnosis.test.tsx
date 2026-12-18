import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import { fetchEvents } from "../api/client";
import type {
  DiagnoseLogsResponse,
  EventRecord,
  EventsResponse,
  HealthResponse,
  JobPlan,
  OperationRecord,
  OperationsResponse,
  ProposeOptimizationResponse,
  SitesResponse,
  ValidationReport,
} from "../api/types";
import { workbenchPlugins } from "../plugins";
import { AIDiagnosis } from "./AIDiagnosis";

const FAILED_OOM_PLAN: JobPlan = {
  plan_id: "plan-pm-oom-001",
  operation_id: "op-pm-oom-001",
  site_id: "nersc-perlmutter",
  pack_name: "usqcd-benchmark",
  spec: {
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    executable: "/global/common/software/m2986/grid/Benchmark_dwf",
    arguments: ["--grid", "24.24.24.64"],
    working_dir: "/pscratch/sd/cosmon/cfo/op-pm-oom-001",
    environment: {},
    resources: {
      nodes: 2,
      gpus_per_node: 4,
      cpus_per_task: 32,
      walltime_minutes: 30,
      queue_or_qos: "regular",
      account: "m2986_g",
      constraint: "gpu",
    },
    stdout_path: "/pscratch/sd/cosmon/cfo/op-pm-oom-001/stdout.log",
    stderr_path: "/pscratch/sd/cosmon/cfo/op-pm-oom-001/stderr.log",
    spool_dir: "/pscratch/sd/cosmon/cfo/op-pm-oom-001/.cfo_spool",
    metadata: {
      code_name: "grid",
      lattice_volume: "24.24.24.64",
      params_used: {
        code_name: "grid",
        lattice_volume: "24.24.24.64",
        ogeom: "1.2.2.4",
        rhs_batch: 16,
        precision: "mixed",
        inject_failure: "GPU_OOM",
      },
    },
  },
  staging_plan: {
    site_id: "nersc-perlmutter",
    target_location: {
      site_id: "nersc-perlmutter",
      tier: "SCRATCH",
      uri: "iri://nersc-perlmutter/scratch/cfo/op-pm-oom-001",
      root_relative_path: "cfo/op-pm-oom-001",
      access_mode: "rw",
      is_primary: true,
    },
    small_files: [],
  },
  idempotency_key: "idem-pm-oom-001",
  compatibility_ok: true,
  compatibility_notes: [],
  created_at: "2027-01-06T14:00:00Z",
};

const VALIDATION_REPORT_MIXED: ValidationReport = {
  validation_id: "val-pm-ok-002",
  operation_id: "op-pm-ok-002",
  dataset_id: "cosmon-ens-42",
  passed: false,
  checks: [
    {
      name: "compatibility_fingerprint",
      passed: true,
      observed: "fp-mobius-24x64",
      threshold: "fp-mobius-24x64",
      message: "Build and dataset compatibility fingerprints match.",
    },
    {
      name: "artifact_checksums",
      passed: true,
      observed: 2,
      threshold: "64-hex sha256",
      message: "All 2 staged artifacts carry valid SHA-256 digests.",
    },
    {
      name: "hmc_acceptance_and_dh",
      passed: false,
      observed: { acceptance_rate: 0.48, max_abs_dh: 6.4 },
      threshold: { min_acceptance: 0.6, max_dh: 5.0 },
      message: "HMC acceptance rate 0.48 below 0.60 and |dH| 6.4 exceeded 5.0.",
    },
    {
      name: "numeric_stability",
      passed: true,
      observed: { plaquette: 0.6184, throughput_gflops: 1680.4 },
      threshold: "finite",
      message: "No NaN or Inf detected across observables and benchmark metrics.",
    },
  ],
  created_at: "2027-01-06T14:30:00Z",
};

const OPERATIONS: OperationRecord[] = [
  {
    operation_id: "op-pm-oom-001",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    facility_job_id: "pm-77101",
    idempotency_key: "idem-pm-oom-001",
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    state: "FAILED",
    plan: FAILED_OOM_PLAN,
    validation: null,
    diagnosis_id: "log-oom-001",
    result_summary: { code_name: "grid" },
    error: "CUDA out of memory",
    submitted_at: "2027-01-06T14:01:00Z",
    updated_at: "2027-01-06T14:04:00Z",
  },
  {
    operation_id: "op-pm-ok-002",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    facility_job_id: "pm-77102",
    idempotency_key: "idem-pm-ok-002",
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    state: "COMPLETED",
    plan: null,
    validation: VALIDATION_REPORT_MIXED,
    diagnosis_id: null,
    result_summary: { code_name: "grid", throughput_gflops: 1680.4 },
    error: null,
    submitted_at: "2027-01-06T14:10:00Z",
    updated_at: "2027-01-06T14:30:00Z",
  },
];

const OOM_DIAGNOSIS_RESPONSE: DiagnoseLogsResponse = {
  diagnosis: {
    log_id: "log-oom-001",
    operation_id: "op-pm-oom-001",
    site_id: "nersc-perlmutter",
    stream: "stderr",
    error_class: "GPU_OOM",
    severity: "fatal",
    summary: "Perlmutter A100 allocator exhausted HBM during multi-RHS DWF solve.",
    excerpt:
      "rank 0: Grid DWF solver rhs_batch=16\nCUDA out of memory: tried to allocate 6.40 GiB on GPU 0\nsrun: error: nid001234: task 0: Exited with exit code 137",
    suggested_fix: "Halve rhs_batch from 16 to 8 and use balanced ogeom 1.2.2.2.",
    suggested_patch: { rhs_batch: 8, ogeom: "1.2.2.2" },
    created_at: "2027-01-06T14:04:05Z",
  },
  historical_matches: [
    {
      log_id: "log-hist-099",
      operation_id: "op-pm-hist-099",
      site_id: "nersc-perlmutter",
      stream: "stderr",
      error_class: "GPU_OOM",
      severity: "error",
      summary: "Prior A100 40GB OOM on 24^3x64 lattice with rhs_batch=16",
      excerpt: "cudaErrorMemoryAllocation on rank 3",
      suggested_fix: "Reducing rhs_batch to 8 resolved OOM with +12% GFLOP/s.",
      suggested_patch: { rhs_batch: 8 },
      created_at: "2026-12-20T09:10:00Z",
    },
  ],
  suggested_patch: { rhs_batch: 8, ogeom: "1.2.2.2" },
};

const EVENTS: EventRecord[] = [
  {
    event_id: "evt-mcp-001",
    source: "mcp",
    event_type: "mcp.tool.cfo_diagnose_and_propose",
    site_id: "nersc-perlmutter",
    operation_id: "op-pm-oom-001",
    payload: { error_class: "GPU_OOM", status: "planned_retry" },
    created_at: "2027-01-06T14:05:00Z",
  },
  {
    event_id: "evt-spool-002",
    source: "spool",
    event_type: "benchmark_metrics_ingested",
    site_id: "nersc-perlmutter",
    operation_id: "op-pm-ok-002",
    payload: { throughput_gflops: 1680.4, status: "COMPLETED" },
    created_at: "2027-01-06T14:30:02Z",
  },
];

const HEALTH_PAYLOAD: HealthResponse = {
  status: "ok",
  backend: "fake",
  site_count: 2,
};

const EMPTY_SITES: SitesResponse = { sites: [] };

function mockJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function getRequestUrl(input: RequestInfo | URL): string {
  if (typeof input === "string") return input;
  if (input instanceof Request) return input.url;
  return input.toString();
}

function createFetchMock(overrides?: {
  onPropose?: (body: unknown) => Response | Promise<Response>;
}) {
  return vi.spyOn(globalThis, "fetch").mockImplementation(
    async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = getRequestUrl(input);
      const method = (init?.method ?? "GET").toUpperCase();

      if (url.startsWith("/api/v1/operations") && method === "GET") {
        return mockJsonResponse({ operations: OPERATIONS } satisfies OperationsResponse);
      }
      if (url === "/api/v1/logs/diagnose" && method === "POST") {
        const body = init?.body ? (JSON.parse(String(init.body)) as { operation_id?: string }) : {};
        if (body.operation_id === "op-pm-oom-001") {
          return mockJsonResponse(OOM_DIAGNOSIS_RESPONSE);
        }
        return mockJsonResponse({
          diagnosis: null,
          historical_matches: [],
          suggested_patch: {},
        } satisfies DiagnoseLogsResponse);
      }
      if (url === "/api/v1/optimize/propose" && method === "POST" && overrides?.onPropose) {
        const body = init?.body ? JSON.parse(String(init.body)) : null;
        return overrides.onPropose(body);
      }
      if (url.startsWith("/api/v1/events") && method === "GET") {
        const parsed = new URL(url, "http://localhost");
        const source = parsed.searchParams.get("source");
        const filtered = source ? EVENTS.filter((e) => e.source === source) : EVENTS;
        return mockJsonResponse({ events: filtered } satisfies EventsResponse);
      }
      if (url === "/api/v1/health") return mockJsonResponse(HEALTH_PAYLOAD);
      if (url === "/api/v1/sites") return mockJsonResponse(EMPTY_SITES);
      return mockJsonResponse({ detail: `Unhandled route: ${method} ${url}` }, 404);
    },
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  window.history.replaceState(null, "", "/");
});

describe("AI Diagnosis & Validation Studio (Slice 2 View 4)", () => {
  it("renders GPU_OOM diagnosis badge, highlighted stderr excerpt, historical matches, and creates a patched retry plan", async () => {
    const proposePayloads: Array<Record<string, unknown>> = [];

    createFetchMock({
      onPropose: (body) => {
        proposePayloads.push(body as Record<string, unknown>);
        const retryPlan: JobPlan = {
          ...FAILED_OOM_PLAN,
          plan_id: "plan-pm-retry-003",
          operation_id: "op-pm-retry-003",
        };
        const retryOp: OperationRecord = {
          ...OPERATIONS[0]!,
          operation_id: "op-pm-retry-003",
          facility_job_id: null,
          state: "PLANNED",
          plan: retryPlan,
          error: null,
        };
        return mockJsonResponse({
          diff: {
            rhs_batch: { before: 16, after: 8 },
            ogeom: { before: "1.2.2.4", after: "1.2.2.2" },
          },
          plan: retryPlan,
          operation: retryOp,
          rollback_version: 1,
        } satisfies ProposeOptimizationResponse);
      },
    });

    render(<AIDiagnosis />);

    const diagCard = await screen.findByRole("region", {
      name: "Log Diagnosis Card",
    });

    await waitFor(() => {
      expect(within(diagCard).getAllByText("GPU_OOM").length).toBeGreaterThanOrEqual(1);
    });

    // Highlighted stderr excerpt & historical match
    expect(within(diagCard).getByText(/CUDA out of memory: tried to allocate/i)).toBeTruthy();
    expect(
      within(diagCard).getByText(/Reducing rhs_batch to 8 resolved OOM/i),
    ).toBeTruthy();
    expect(within(diagCard).getByText(/→ 8/)).toBeTruthy();

    // One-click Create Patched Retry Plan
    fireEvent.click(
      within(diagCard).getByRole("button", { name: /create patched retry plan/i }),
    );

    await waitFor(() => {
      expect(proposePayloads).toHaveLength(1);
    });

    expect(proposePayloads[0]).toMatchObject({
      scope_key: "usqcd-benchmark:nersc-perlmutter:grid",
      site_id: "nersc-perlmutter",
      pack_name: "usqcd-benchmark",
      base_operation_id: "op-pm-oom-001",
      candidate_params: {
        code_name: "grid",
        lattice_volume: "24.24.24.64",
        ogeom: "1.2.2.2",
        rhs_batch: 8,
        precision: "mixed",
        nodes: 2,
        gpus_per_node: 4,
        walltime_minutes: 30,
        queue_or_qos: "regular",
        account: "m2986_g",
      },
    });
    expect(
      "inject_failure" in
        ((proposePayloads[0]!.candidate_params as Record<string, unknown>) ?? {}),
    ).toBe(false);

    await waitFor(() => {
      expect(within(diagCard).getByText("plan-pm-retry-003")).toBeTruthy();
      expect(within(diagCard).getByText(/op-pm-retry-003/)).toBeTruthy();
    });
  });

  it("renders Validation Gate Scorecard with all 4 checks pass/fail for a completed operation", async () => {
    createFetchMock();

    render(<AIDiagnosis />);
    await screen.findByRole("region", { name: "Operation Selector" });

    // Switch inspected operation to op-pm-ok-002 (has 4-check ValidationReport)
    fireEvent.change(screen.getByLabelText("Inspect operation"), {
      target: { value: "op-pm-ok-002" },
    });

    const scorecard = screen.getByRole("region", {
      name: "Validation Gate Scorecard",
    });

    await waitFor(() => {
      expect(within(scorecard).getByText("compatibility_fingerprint")).toBeTruthy();
    });

    expect(within(scorecard).getByText("artifact_checksums")).toBeTruthy();
    expect(within(scorecard).getByText("hmc_acceptance_and_dh")).toBeTruthy();
    expect(within(scorecard).getByText("numeric_stability")).toBeTruthy();
    expect(within(scorecard).getByText("3/4 checks passed")).toBeTruthy();
    expect(within(scorecard).getAllByText("PASS")).toHaveLength(3);
    expect(within(scorecard).getAllByText("FAIL")).toHaveLength(1);
    expect(within(scorecard).getByText("FAILED")).toBeTruthy();
  });

  it("renders live MCP & Spool Activity Feed with source filter and registers ai-diagnosis plugin in App", async () => {
    const fetchSpy = createFetchMock();

    render(<AIDiagnosis />);

    const feed = await screen.findByRole("region", {
      name: "Live MCP & Spool Activity Feed",
    });

    await waitFor(() => {
      expect(within(feed).getByText("mcp.tool.cfo_diagnose_and_propose")).toBeTruthy();
      expect(within(feed).getByText("benchmark_metrics_ingested")).toBeTruthy();
    });

    // Filter to MCP events only
    fireEvent.click(within(feed).getByRole("button", { name: "MCP" }));
    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledWith(
        "/api/v1/events?source=mcp",
        expect.objectContaining({ method: "GET" }),
      );
      expect(within(feed).getByText("mcp.tool.cfo_diagnose_and_propose")).toBeTruthy();
      expect(within(feed).queryByText("benchmark_metrics_ingested")).toBeNull();
    });

    // Filter to Spool events only
    fireEvent.click(within(feed).getByRole("button", { name: "Spool" }));
    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledWith(
        "/api/v1/events?source=spool",
        expect.objectContaining({ method: "GET" }),
      );
      expect(within(feed).getByText("benchmark_metrics_ingested")).toBeTruthy();
      expect(within(feed).queryByText("mcp.tool.cfo_diagnose_and_propose")).toBeNull();
    });

    // Verify fetchEvents client helper query serialization
    await fetchEvents({ source: "spool", operation_id: "op-pm-ok-002", limit: 25 });
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/events?source=spool&operation_id=op-pm-ok-002&limit=25",
      expect.objectContaining({ method: "GET" }),
    );

    cleanup();

    const plugin = workbenchPlugins.find((p) => p.id === "ai-diagnosis");
    expect(plugin?.label).toBe("AI Diagnosis");
    expect(plugin?.badge).toBe("MCP");

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: /AI Diagnosis/i }));

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "AI Diagnosis & Validation Studio" }),
      ).toBeTruthy();
    });
  });
});
