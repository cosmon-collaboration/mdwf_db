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
import { fetchBenchmarks } from "../api/client";
import type {
  BenchmarkComparisonRow,
  BenchmarksResponse,
  HealthResponse,
  PromoteDefaultsResponse,
  SitesResponse,
} from "../api/types";
import { workbenchPlugins } from "../plugins";
import { Benchmarks } from "./Benchmarks";

const BENCHMARK_ROWS: BenchmarkComparisonRow[] = [
  {
    benchmark_id: "bench-pm-opt-002",
    operation_id: "op-pm-002",
    site_id: "nersc-perlmutter",
    build_id: "build-grid-pm-a100",
    code_name: "grid",
    problem_size: "24.24.24.64",
    node_count: 2,
    gpu_count: 8,
    wall_seconds: 185.0,
    throughput_gflops: 1680.4,
    time_to_solution_s: 142.3,
    memory_hwm_gb: 29.4,
    solver_iterations: 412,
    params_used: {
      code_name: "grid",
      ogeom: "1.2.2.2",
      rhs_batch: 8,
      precision: "mixed",
      nodes: 2,
    },
    metrics_json: { plaquette: 0.6184 },
    recorded_at: "2027-01-06T12:15:00Z",
    speedup_vs_baseline: 1.4,
    scope_key: "usqcd-benchmark:nersc-perlmutter:grid",
    validation_passed: true,
    validation_id: "val-pm-002",
  },
  {
    benchmark_id: "bench-fr-unval-003",
    operation_id: "op-fr-003",
    site_id: "olcf-frontier-sim",
    build_id: "build-quda-fr-mi250x",
    code_name: "quda",
    problem_size: "24.24.24.64",
    node_count: 2,
    gpu_count: 16,
    wall_seconds: 210.0,
    throughput_gflops: 1510.2,
    time_to_solution_s: 164.8,
    memory_hwm_gb: 44.8,
    solver_iterations: 440,
    params_used: {
      code_name: "quda",
      ogeom: "2.2.2.2",
      rhs_batch: 16,
      precision: "mixed",
      nodes: 2,
    },
    metrics_json: { plaquette: 0.6181 },
    recorded_at: "2027-01-06T11:40:00Z",
    speedup_vs_baseline: 1.26,
    scope_key: "usqcd-benchmark:olcf-frontier-sim:quda",
    validation_passed: false,
    validation_id: null,
  },
  {
    benchmark_id: "bench-pm-base-001",
    operation_id: "op-pm-001",
    site_id: "nersc-perlmutter",
    build_id: "build-grid-pm-a100",
    code_name: "grid",
    problem_size: "24.24.24.64",
    node_count: 2,
    gpu_count: 8,
    wall_seconds: 255.0,
    throughput_gflops: 1200.0,
    time_to_solution_s: 199.5,
    memory_hwm_gb: 34.2,
    solver_iterations: 425,
    params_used: {
      code_name: "grid",
      ogeom: "1.1.2.4",
      rhs_batch: 16,
      precision: "double",
      nodes: 2,
    },
    metrics_json: { plaquette: 0.6184 },
    recorded_at: "2027-01-06T10:00:00Z",
    speedup_vs_baseline: 1.0,
    scope_key: "usqcd-benchmark:nersc-perlmutter:grid",
    validation_passed: true,
    validation_id: "val-pm-001",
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
  benchmarks?: BenchmarkComparisonRow[];
  onPromote?: (body: unknown) => Response | Promise<Response>;
}) {
  const rows = overrides?.benchmarks ?? BENCHMARK_ROWS;
  return vi.spyOn(globalThis, "fetch").mockImplementation(
    async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = getRequestUrl(input);
      const method = (init?.method ?? "GET").toUpperCase();

      if (url.startsWith("/api/v1/benchmarks") && method === "GET") {
        return mockJsonResponse({ benchmarks: rows } satisfies BenchmarksResponse);
      }
      if (url === "/api/v1/defaults/promote" && method === "POST" && overrides?.onPromote) {
        const parsed = init?.body ? JSON.parse(String(init.body)) : null;
        return overrides.onPromote(parsed);
      }
      if (url === "/api/v1/health") {
        return mockJsonResponse(HEALTH_PAYLOAD);
      }
      if (url === "/api/v1/sites") {
        return mockJsonResponse(EMPTY_SITES);
      }
      return mockJsonResponse({ detail: `Unhandled route: ${method} ${url}` }, 404);
    },
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  window.history.replaceState(null, "", "/");
});

describe("Benchmarks view (Slice 2 View 3)", () => {
  it("renders Perlmutter vs Frontier Recharts comparisons, ranked lineage table, and code/site filters", async () => {
    const fetchSpy = createFetchMock();

    render(<Benchmarks />);

    const chartsRegion = await screen.findByRole("region", {
      name: "Cross-Facility Benchmark Charts",
    });
    expect(within(chartsRegion).getByText("NERSC Perlmutter")).toBeTruthy();
    expect(within(chartsRegion).getByText("OLCF Frontier")).toBeTruthy();
    expect(chartsRegion.querySelectorAll("svg.recharts-surface").length).toBeGreaterThanOrEqual(2);

    // Toggle secondary chart to Memory HWM
    fireEvent.click(within(chartsRegion).getByRole("button", { name: "Memory (GB)" }));
    expect(within(chartsRegion).getByText(/Memory HWM \(GB/i)).toBeTruthy();

    const tableRegion = screen.getByRole("region", { name: "Ranked Benchmarks" });
    expect(within(tableRegion).getByText(/bench-pm-opt-002/)).toBeTruthy();
    expect(within(tableRegion).getByText(/bench-fr-unval-003/)).toBeTruthy();
    expect(within(tableRegion).getByText(/bench-pm-base-001/)).toBeTruthy();
    expect(within(tableRegion).getByText("op:op-pm-002")).toBeTruthy();
    expect(within(tableRegion).getByText("ogeom=1.2.2.2")).toBeTruthy();

    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/benchmarks",
      expect.objectContaining({ method: "GET" }),
    );

    // Filter by site: Frontier only
    fireEvent.change(screen.getByLabelText("Filter by site"), {
      target: { value: "olcf-frontier-sim" },
    });
    expect(within(tableRegion).queryByText(/bench-pm-opt-002/)).toBeNull();
    expect(within(tableRegion).getByText(/bench-fr-unval-003/)).toBeTruthy();

    // Reset filters
    fireEvent.click(screen.getByRole("button", { name: /^reset$/i }));
    expect(within(tableRegion).getByText(/bench-pm-opt-002/)).toBeTruthy();
  });

  it("disables Promote to Versioned Defaults with an explicit reason when validation_passed is false", async () => {
    const promoteSpy = vi.fn();
    createFetchMock({
      onPromote: (body) => {
        promoteSpy(body);
        return mockJsonResponse({ detail: "Should not be called" }, 400);
      },
    });

    render(<Benchmarks />);
    await screen.findByRole("region", { name: "Ranked Benchmarks" });

    // Select the unvalidated Frontier run as candidate
    fireEvent.click(
      screen.getByRole("button", {
        name: "Select bench-fr-unval-003 as candidate",
      }),
    );

    const diffRegion = screen.getByRole("region", {
      name: "Baseline vs Candidate Comparison",
    });
    expect(within(diffRegion).getByText("Unvalidated · op-fr-003")).toBeTruthy();

    const promoteBtn = within(diffRegion).getByRole("button", {
      name: /promote to versioned defaults/i,
    }) as HTMLButtonElement;
    expect(promoteBtn.disabled).toBe(true);
    expect(
      within(diffRegion).getByText(
        /Promotion blocked: operation op-fr-003 has not passed validation/i,
      ),
    ).toBeTruthy();

    fireEvent.click(promoteBtn);
    expect(promoteSpy).not.toHaveBeenCalled();
  });

  it("promotes a validated candidate via POST /api/v1/defaults/promote with run-bound lineage only (no free-form params)", async () => {
    const promotePayloads: Array<Record<string, unknown>> = [];

    createFetchMock({
      onPromote: (body) => {
        promotePayloads.push(body as Record<string, unknown>);
        return mockJsonResponse({
          defaults: {
            scope_key: "usqcd-benchmark:nersc-perlmutter:grid",
            version: 2,
            is_active: true,
            params: BENCHMARK_ROWS[0]!.params_used,
            source_benchmark_id: "bench-pm-opt-002",
            source_operation_id: "op-pm-002",
            source_validation_id: "val-pm-002",
            previous_version: 1,
            rationale: String((body as Record<string, unknown>).rationale ?? ""),
            promoted_at: "2027-01-06T12:20:00Z",
          },
        } satisfies PromoteDefaultsResponse);
      },
    });

    render(<Benchmarks />);

    const diffRegion = await screen.findByRole("region", {
      name: "Baseline vs Candidate Comparison",
    });

    // Default candidate is bench-pm-opt-002 (validated) vs baseline bench-pm-base-001
    expect(within(diffRegion).getByText("Validated · op-pm-002")).toBeTruthy();
    expect(within(diffRegion).getByText("+40.0%")).toBeTruthy();
    expect(within(diffRegion).getByText("-4.8 GB")).toBeTruthy();

    const rationaleInput = within(diffRegion).getByLabelText("Promotion Rationale");
    fireEvent.change(rationaleInput, {
      target: { value: "Promote validated Perlmutter Grid tuned run" },
    });

    const promoteBtn = within(diffRegion).getByRole("button", {
      name: /promote to versioned defaults/i,
    }) as HTMLButtonElement;
    expect(promoteBtn.disabled).toBe(false);
    fireEvent.click(promoteBtn);

    await waitFor(() => {
      expect(promotePayloads).toHaveLength(1);
    });

    expect(promotePayloads[0]).toEqual({
      scope_key: "usqcd-benchmark:nersc-perlmutter:grid",
      operation_id: "op-pm-002",
      benchmark_id: "bench-pm-opt-002",
      rationale: "Promote validated Perlmutter Grid tuned run",
    });
    expect("params" in promotePayloads[0]!).toBe(false);

    await waitFor(() => {
      expect(
        within(diffRegion).getByText(/Promoted Defaults Version v2 active/i),
      ).toBeTruthy();
      expect(within(diffRegion).getByText(/val:val-pm-002/)).toBeTruthy();
    });
  });

  it("serializes query params in fetchBenchmarks and navigates to Benchmarks plugin tab in App", async () => {
    const fetchSpy = createFetchMock();
    await fetchBenchmarks({ code_name: "grid", site_id: "nersc-perlmutter", limit: 10 });
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/benchmarks?code_name=grid&site_id=nersc-perlmutter&limit=10",
      expect.objectContaining({ method: "GET" }),
    );

    const plugin = workbenchPlugins.find((p) => p.id === "benchmarks");
    expect(plugin?.label).toBe("Benchmarks");
    expect(plugin?.badge).toBe("USQCD");

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: /Benchmarks/i }));

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "Cross-Facility Benchmarks" }),
      ).toBeTruthy();
    });
  });

  it("surfaces backend rejection errors when promotion returns HTTP 409 conflict", async () => {
    createFetchMock({
      onPromote: () =>
        mockJsonResponse(
          { detail: "Scope mismatch: benchmark belongs to another site" },
          409,
        ),
    });

    render(<Benchmarks />);
    const diffRegion = await screen.findByRole("region", {
      name: "Baseline vs Candidate Comparison",
    });

    fireEvent.click(
      within(diffRegion).getByRole("button", {
        name: /promote to versioned defaults/i,
      }),
    );

    await waitFor(() => {
      expect(
        within(diffRegion).getByText(/Scope mismatch: benchmark belongs to another site/i),
      ).toBeTruthy();
    });
  });
});
