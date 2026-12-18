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
import { fetchOperations } from "../api/client";
import type {
  DatasetsResponse,
  HealthResponse,
  JobPlan,
  OperationRecord,
  OperationsResponse,
  PlanJobResponse,
  SitesResponse,
  SubmitJobResponse,
  SyncOperationResponse,
} from "../api/types";
import { workbenchPlugins } from "../plugins";
import { Jobs } from "./Jobs";

const PLANNED_PERLMUTTER_PLAN: JobPlan = {
  plan_id: "plan-pm-001",
  operation_id: "op-pm-planned-001",
  site_id: "nersc-perlmutter",
  pack_name: "usqcd-benchmark",
  spec: {
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    executable: "/global/common/software/m2986/grid/Benchmark_dwf_fp32",
    arguments: ["--grid", "24.24.24.64", "--mpi", "1.2.2.4"],
    working_dir: "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001",
    environment: {
      CFO_SPOOL_DIR: "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001/.cfo_spool",
      MPICH_GPU_SUPPORT_ENABLED: "1",
    },
    resources: {
      nodes: 4,
      gpus_per_node: 4,
      cpus_per_task: 32,
      walltime_minutes: 45,
      queue_or_qos: "regular",
      account: "m2986_g",
      constraint: "gpu",
    },
    stdout_path: "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001/stdout.log",
    stderr_path: "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001/stderr.log",
    spool_dir: "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001/.cfo_spool",
    metadata: { source: "mcp" },
  },
  staging_plan: {
    site_id: "nersc-perlmutter",
    target_location: {
      site_id: "nersc-perlmutter",
      tier: "SCRATCH",
      uri: "iri://nersc-perlmutter/scratch/cfo/runs/op-pm-planned-001",
      root_relative_path: "cfo/runs/op-pm-planned-001",
      access_mode: "rw",
      is_primary: true,
    },
    small_files: [
      {
        relative_path: "run_benchmark.sh",
        content_base64: "IyEvYmluL2Jhc2gK",
        sha256: "a1b2c3d4e5f60718293a4b5c6d7e8f9011223344556677889900aabbccddeeff",
        byte_size: 1480,
        mode: "0755",
        kind: "script",
      },
      {
        relative_path: "params.json",
        content_base64: "e30K",
        sha256: "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100",
        byte_size: 312,
        mode: "0644",
        kind: "input",
      },
    ],
  },
  idempotency_key:
    "idem-pm-planned-9f8e7d6c5b4a3210fedcba9876543210",
  compatibility_ok: true,
  compatibility_notes: [
    "Build build-grid-pm-a100 matches dataset compatibility fingerprint.",
  ],
  created_at: "2027-01-05T14:10:00Z",
};

const INITIAL_OPERATIONS: OperationRecord[] = [
  {
    operation_id: "op-pm-planned-001",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    facility_job_id: null,
    idempotency_key: PLANNED_PERLMUTTER_PLAN.idempotency_key,
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    state: "PLANNED",
    plan: PLANNED_PERLMUTTER_PLAN,
    validation: null,
    diagnosis_id: null,
    result_summary: {},
    error: null,
    submitted_at: null,
    updated_at: "2027-01-05T14:10:00Z",
  },
  {
    operation_id: "op-pm-run-002",
    site_id: "nersc-perlmutter",
    resource_id: "perlmutter-gpu",
    facility_job_id: "pm-39481022",
    idempotency_key: "idem-pm-run-11223344556677889900aabbccdd",
    dataset_id: "cosmon-ens-42",
    build_id: "build-grid-pm-a100",
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    state: "RUNNING",
    plan: null,
    validation: null,
    diagnosis_id: null,
    result_summary: {},
    error: null,
    submitted_at: "2027-01-05T13:55:00Z",
    updated_at: "2027-01-05T14:05:00Z",
  },
  {
    operation_id: "op-fr-done-003",
    site_id: "olcf-frontier-sim",
    resource_id: "frontier-gpu",
    facility_job_id: "fr-880142",
    idempotency_key: "idem-fr-done-abcdef0123456789abcdef01",
    dataset_id: "ds-cfo-frontier-01",
    build_id: "build-quda-frontier-mi250x",
    job_kind: "benchmark",
    pack_name: "usqcd-benchmark",
    state: "COMPLETED",
    plan: null,
    validation: { passed: true },
    diagnosis_id: null,
    result_summary: { throughput_gflops: 1420.5 },
    error: null,
    submitted_at: "2027-01-05T12:00:00Z",
    updated_at: "2027-01-05T12:42:00Z",
  },
];

const INITIAL_DATASETS: DatasetsResponse = {
  datasets: [
    {
      dataset_id: "cosmon-ens-42",
      workspace: "cosmon",
      domain_scheme: "lattice.qcd",
      pack_schema: "cosmon.mobius_dwf",
      visibility: "collaboration",
      compatibility_fingerprint: "fp-mobius-dwf-24x64-b213",
      domain_metadata: {
        nickname: "b2.13_24x64_Ls16",
        beta: 2.13,
        Ls: 16,
        volume: "24.24.24.64",
      },
      locations: [
        {
          site_id: "nersc-perlmutter",
          tier: "PROJECT",
          uri: "iri://nersc-perlmutter/project/m2986/cosmon/ens42",
          root_relative_path: "cosmon/ens42",
          access_mode: "ro",
          is_primary: true,
        },
        {
          site_id: "olcf-frontier-sim",
          tier: "ARCHIVE",
          uri: "iri://olcf-frontier-sim/archive/lgt104/cosmon/ens42",
          root_relative_path: "cosmon/ens42",
          access_mode: "ro",
          is_primary: false,
        },
      ],
      legacy_ensemble_id: 42,
    },
    {
      dataset_id: "ds-cfo-frontier-01",
      workspace: "usqcd-ldrd",
      domain_scheme: "lattice.qcd",
      pack_schema: "cfo.hisq_benchmark",
      visibility: "public",
      compatibility_fingerprint: "fp-hisq-32x64",
      domain_metadata: {
        volume: "32.32.32.64",
        precision: "mixed",
      },
      locations: [
        {
          site_id: "olcf-frontier-sim",
          tier: "SCRATCH",
          uri: "iri://olcf-frontier-sim/scratch/lgt104/bench01",
          root_relative_path: "lgt104/bench01",
          access_mode: "rw",
          is_primary: true,
        },
      ],
      legacy_ensemble_id: null,
    },
  ],
};

const HEALTH_PAYLOAD: HealthResponse = {
  status: "ok",
  backend: "fake",
  site_count: 2,
};

const EMPTY_SITES_PAYLOAD: SitesResponse = {
  sites: [],
};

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

function createStandardFetchMock(overrides?: {
  operations?: OperationRecord[];
  datasets?: DatasetsResponse;
  onPlan?: (body: unknown) => Response | Promise<Response>;
  onSubmit?: (body: unknown) => Response | Promise<Response>;
  onSync?: (url: string) => Response | Promise<Response>;
}) {
  const ops = overrides?.operations ?? INITIAL_OPERATIONS;
  const ds = overrides?.datasets ?? INITIAL_DATASETS;

  return vi.spyOn(globalThis, "fetch").mockImplementation(
    async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = getRequestUrl(input);
      const method = (init?.method ?? "GET").toUpperCase();

      if (url.startsWith("/api/v1/operations") && method === "GET") {
        return mockJsonResponse({ operations: ops } satisfies OperationsResponse);
      }
      if (url.startsWith("/api/v1/datasets") && method === "GET") {
        return mockJsonResponse(ds);
      }
      if (url === "/api/v1/jobs/plan" && method === "POST" && overrides?.onPlan) {
        const parsed = init?.body ? JSON.parse(String(init.body)) : null;
        return overrides.onPlan(parsed);
      }
      if (
        url === "/api/v1/jobs/submit" &&
        method === "POST" &&
        overrides?.onSubmit
      ) {
        const parsed = init?.body ? JSON.parse(String(init.body)) : null;
        return overrides.onSubmit(parsed);
      }
      if (
        url.startsWith("/api/v1/jobs/") &&
        url.endsWith("/sync") &&
        method === "POST" &&
        overrides?.onSync
      ) {
        return overrides.onSync(url);
      }
      if (url === "/api/v1/health") {
        return mockJsonResponse(HEALTH_PAYLOAD);
      }
      if (url === "/api/v1/sites") {
        return mockJsonResponse(EMPTY_SITES_PAYLOAD);
      }
      return mockJsonResponse({ detail: `Unhandled mock route: ${method} ${url}` }, 404);
    },
  );
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  window.history.replaceState(null, "", "/");
});

describe("Jobs view (Slice 1 View 2)", () => {
  it("renders dual-site operations and filters by site and state", async () => {
    const fetchSpy = createStandardFetchMock();

    render(<Jobs />);

    const tableRegion = await screen.findByRole("region", {
      name: "Cross-Facility Operations",
    });

    expect(within(tableRegion).getByText("op-pm-planned-001")).toBeTruthy();
    expect(within(tableRegion).getByText("op-pm-run-002")).toBeTruthy();
    expect(within(tableRegion).getByText("op-fr-done-003")).toBeTruthy();
    expect(within(tableRegion).getByText("Unassigned")).toBeTruthy();
    expect(within(tableRegion).getByText("pm-39481022")).toBeTruthy();
    expect(within(tableRegion).getByText("fr-880142")).toBeTruthy();

    // Verify initial GET endpoints match locked API contracts
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/operations",
      expect.objectContaining({ method: "GET" }),
    );
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/datasets?include_cosmon=true",
      expect.objectContaining({ method: "GET" }),
    );

    // Filter by site: olcf-frontier-sim
    const siteSelect = screen.getByLabelText("Filter by site");
    fireEvent.change(siteSelect, { target: { value: "olcf-frontier-sim" } });

    expect(within(tableRegion).queryByText("op-pm-planned-001")).toBeNull();
    expect(within(tableRegion).queryByText("op-pm-run-002")).toBeNull();
    expect(within(tableRegion).getByText("op-fr-done-003")).toBeTruthy();

    // Switch back to all sites, then filter by state: RUNNING
    fireEvent.change(siteSelect, { target: { value: "all" } });
    const stateSelect = screen.getByLabelText("Filter by state");
    fireEvent.change(stateSelect, { target: { value: "RUNNING" } });

    expect(within(tableRegion).queryByText("op-pm-planned-001")).toBeNull();
    expect(within(tableRegion).getByText("op-pm-run-002")).toBeTruthy();
    expect(within(tableRegion).queryByText("op-fr-done-003")).toBeNull();

    // Reset filters restores all rows
    fireEvent.click(screen.getByRole("button", { name: /^reset$/i }));
    expect(within(tableRegion).getByText("op-pm-planned-001")).toBeTruthy();
    expect(within(tableRegion).getByText("op-fr-done-003")).toBeTruthy();
  });

  it("inspects a PLANNED job, opens the guarded confirmation modal, submits with confirm=true, and updates UI without stale state", async () => {
    const submittedPayloads: unknown[] = [];

    createStandardFetchMock({
      onSubmit: (body) => {
        submittedPayloads.push(body);
        const submittedOp: OperationRecord = {
          ...INITIAL_OPERATIONS[0]!,
          state: "QUEUED",
          facility_job_id: "pm-9910042",
          submitted_at: "2027-01-05T14:15:00Z",
          updated_at: "2027-01-05T14:15:01Z",
        };
        return mockJsonResponse({
          operation: submittedOp,
        } satisfies SubmitJobResponse);
      },
    });

    render(<Jobs />);

    const pendingSection = await screen.findByRole("region", {
      name: "Pending Approval",
    });
    expect(within(pendingSection).getByText("1 PLANNED")).toBeTruthy();
    expect(within(pendingSection).getByText("plan-pm-001")).toBeTruthy();

    // Inspect the planned operation
    fireEvent.click(
      within(pendingSection).getByRole("button", { name: /inspect plan/i }),
    );

    const inspector = await screen.findByRole("region", {
      name: "Job Plan Inspector",
    });
    expect(
      within(inspector).getByText(/Benchmark_dwf_fp32 --grid 24\.24\.24\.64/),
    ).toBeTruthy();
    expect(
      within(inspector).getByText(
        "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001",
      ),
    ).toBeTruthy();
    expect(
      within(inspector).getByText(
        "/pscratch/sd/cosmon/cfo/runs/op-pm-planned-001/.cfo_spool",
      ),
    ).toBeTruthy();
    expect(within(inspector).getByText("run_benchmark.sh")).toBeTruthy();
    expect(within(inspector).getByText("params.json")).toBeTruthy();
    expect(within(inspector).getByText("sha256:a1b2c3d4e5f6")).toBeTruthy();
    expect(within(inspector).getByText("1.4 KiB")).toBeTruthy();
    expect(
      within(inspector).getByText(
        /Build build-grid-pm-a100 matches dataset compatibility fingerprint/i,
      ),
    ).toBeTruthy();

    // Open guarded Approve & Submit confirmation modal from inspector
    fireEvent.click(
      within(inspector).getByRole("button", { name: /approve & submit/i }),
    );

    const dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByText("plan-pm-001")).toBeTruthy();
    expect(within(dialog).getByText(/nersc-perlmutter/)).toBeTruthy();
    expect(
      within(dialog).getByText(/4 nodes · 4 GPUs\/node \(16 GPUs total\)/),
    ).toBeTruthy();
    expect(
      within(dialog).getByText(PLANNED_PERLMUTTER_PLAN.idempotency_key),
    ).toBeTruthy();

    // Confirm submission
    fireEvent.click(
      within(dialog).getByRole("button", { name: /confirm & submit/i }),
    );

    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    expect(submittedPayloads).toEqual([
      { plan_id: "plan-pm-001", confirm: true },
    ]);

    // Pending Approval queue is now empty and operations table shows QUEUED + facility_job_id
    await waitFor(() => {
      expect(within(pendingSection).getByText("0 PLANNED")).toBeTruthy();
      expect(
        within(pendingSection).getByText(/No planned jobs awaiting approval/i),
      ).toBeTruthy();
    });

    const tableRegion = screen.getByRole("region", {
      name: "Cross-Facility Operations",
    });
    const opRow = within(tableRegion)
      .getByText("op-pm-planned-001")
      .closest("tr");
    expect(opRow).not.toBeNull();
    expect(within(opRow!).getByText("QUEUED")).toBeTruthy();
    expect(within(opRow!).getByText("pm-9910042")).toBeTruthy();
  });

  it("disables Sync on PLANNED rows and calls POST /api/v1/jobs/{operation_id}/sync for submitted rows", async () => {
    const syncedUrls: string[] = [];

    createStandardFetchMock({
      onSync: (url) => {
        syncedUrls.push(url);
        const syncedOp: OperationRecord = {
          ...INITIAL_OPERATIONS[1]!,
          state: "COMPLETED",
          updated_at: "2027-01-05T14:20:00Z",
        };
        return mockJsonResponse({
          operation: syncedOp,
        } satisfies SyncOperationResponse);
      },
    });

    render(<Jobs />);

    await screen.findByRole("region", { name: "Cross-Facility Operations" });

    // PLANNED row Sync button must be disabled
    const plannedSyncBtn = screen.getByRole("button", {
      name: "Sync op-pm-planned-001",
    }) as HTMLButtonElement;
    expect(plannedSyncBtn.disabled).toBe(true);

    // RUNNING row Sync button is enabled and triggers POST /api/v1/jobs/{id}/sync
    const runningSyncBtn = screen.getByRole("button", {
      name: "Sync op-pm-run-002",
    }) as HTMLButtonElement;
    expect(runningSyncBtn.disabled).toBe(false);

    fireEvent.click(runningSyncBtn);

    await waitFor(() => {
      expect(syncedUrls).toEqual(["/api/v1/jobs/op-pm-run-002/sync"]);
    });

    const tableRegion = screen.getByRole("region", {
      name: "Cross-Facility Operations",
    });
    const syncedRow = within(tableRegion)
      .getByText("op-pm-run-002")
      .closest("tr");
    expect(syncedRow).not.toBeNull();
    await waitFor(() => {
      expect(within(syncedRow!).getByText("COMPLETED")).toBeTruthy();
    });
  });

  it("submits the dry-run Plan form to POST /api/v1/jobs/plan and adds the new PLANNED job to Pending Approval", async () => {
    const planRequests: unknown[] = [];

    const newFrontierPlan: JobPlan = {
      plan_id: "plan-fr-new-009",
      operation_id: "op-fr-planned-009",
      site_id: "olcf-frontier-sim",
      pack_name: "usqcd-benchmark",
      spec: {
        job_kind: "benchmark",
        pack_name: "usqcd-benchmark",
        site_id: "olcf-frontier-sim",
        resource_id: "frontier-gpu",
        dataset_id: null,
        build_id: null,
        executable: "/lustre/orion/lgt104/quda/dslash_test",
        arguments: ["--dim", "24", "24", "24", "64"],
        working_dir: "/lustre/orion/lgt104/scratch/cfo/op-fr-planned-009",
        environment: {
          CFO_SPOOL_DIR:
            "/lustre/orion/lgt104/scratch/cfo/op-fr-planned-009/.cfo_spool",
        },
        resources: {
          nodes: 2,
          gpus_per_node: 8,
          cpus_per_task: 7,
          walltime_minutes: 30,
          queue_or_qos: "batch",
          account: "lgt104",
          constraint: null,
        },
        stdout_path: "/lustre/orion/lgt104/scratch/cfo/op-fr-planned-009/out.log",
        stderr_path: "/lustre/orion/lgt104/scratch/cfo/op-fr-planned-009/err.log",
        spool_dir:
          "/lustre/orion/lgt104/scratch/cfo/op-fr-planned-009/.cfo_spool",
        metadata: {},
      },
      staging_plan: {
        site_id: "olcf-frontier-sim",
        target_location: {
          site_id: "olcf-frontier-sim",
          tier: "SCRATCH",
          uri: "iri://olcf-frontier-sim/scratch/lgt104/op-fr-planned-009",
          root_relative_path: "lgt104/op-fr-planned-009",
          access_mode: "rw",
          is_primary: true,
        },
        small_files: [
          {
            relative_path: "frontier_runner.sh",
            content_base64: "IyEvYmluL2Jhc2gK",
            sha256: "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
            byte_size: 820,
            mode: "0755",
            kind: "script",
          },
        ],
      },
      idempotency_key: "idem-fr-new-009-abcdef123456",
      compatibility_ok: true,
      compatibility_notes: ["Frontier HIP preset validated."],
      created_at: "2027-01-05T14:30:00Z",
    };

    createStandardFetchMock({
      onPlan: (body) => {
        planRequests.push(body);
        const plannedOp: OperationRecord = {
          operation_id: newFrontierPlan.operation_id,
          site_id: newFrontierPlan.site_id,
          resource_id: "frontier-gpu",
          facility_job_id: null,
          idempotency_key: newFrontierPlan.idempotency_key,
          dataset_id: null,
          build_id: null,
          job_kind: "benchmark",
          pack_name: "usqcd-benchmark",
          state: "PLANNED",
          plan: newFrontierPlan,
          validation: null,
          diagnosis_id: null,
          result_summary: {},
          error: null,
          submitted_at: null,
          updated_at: "2027-01-05T14:30:00Z",
        };
        return mockJsonResponse({
          plan: newFrontierPlan,
          operation: plannedOp,
        } satisfies PlanJobResponse);
      },
    });

    render(<Jobs />);
    await screen.findByRole("region", { name: "Pending Approval" });

    // Open New Dry-Run Plan form
    fireEvent.click(screen.getByRole("button", { name: /new dry-run plan/i }));

    const formSection = await screen.findByRole("region", {
      name: "New Dry-Run Plan",
    });

    // Switch site to olcf-frontier-sim and code to quda
    fireEvent.change(within(formSection).getByLabelText("Target Site"), {
      target: { value: "olcf-frontier-sim" },
    });
    fireEvent.change(within(formSection).getByLabelText("USQCD Code"), {
      target: { value: "quda" },
    });

    // Verify site preset auto-switched GPUs/node, queue, and account for Frontier
    expect(
      (within(formSection).getByLabelText("GPUs / Node") as HTMLInputElement)
        .value,
    ).toBe("8");
    expect(
      (within(formSection).getByLabelText("Account") as HTMLInputElement).value,
    ).toBe("lgt104");

    fireEvent.click(
      within(formSection).getByRole("button", {
        name: /generate dry-run plan/i,
      }),
    );

    await waitFor(() => {
      expect(planRequests).toHaveLength(1);
    });

    expect(planRequests[0]).toEqual({
      pack_name: "usqcd-benchmark",
      site_id: "olcf-frontier-sim",
      params: {
        code_name: "quda",
        lattice_volume: "24.24.24.64",
        ogeom: "1.2.2.4",
        nodes: 2,
        gpus_per_node: 8,
        walltime_minutes: 30,
        queue_or_qos: "batch",
        account: "lgt104",
        precision: "mixed",
        rhs_batch: 8,
      },
      dataset_id: null,
      build_id: null,
    });

    // New planned job is immediately surfaced in Pending Approval AND inspected
    const pendingSection = screen.getByRole("region", {
      name: "Pending Approval",
    });
    await waitFor(() => {
      expect(within(pendingSection).getByText("2 PLANNED")).toBeTruthy();
      expect(within(pendingSection).getByText("plan-fr-new-009")).toBeTruthy();
    });

    const inspector = screen.getByRole("region", {
      name: "Job Plan Inspector",
    });
    expect(within(inspector).getByText("frontier_runner.sh")).toBeTruthy();
  });

  it("renders read-only CoSMoN Perlmutter ensembles card with legacy_ensemble_id, metadata tags, and multi-site locations", async () => {
    createStandardFetchMock();

    render(<Jobs />);

    const cosmonSection = await screen.findByRole("region", {
      name: "CoSMoN Perlmutter Ensembles",
    });

    expect(within(cosmonSection).getByText("Ensemble #42")).toBeTruthy();
    expect(within(cosmonSection).getByText("cosmon.mobius_dwf")).toBeTruthy();
    expect(within(cosmonSection).getByText("collaboration")).toBeTruthy();
    expect(within(cosmonSection).getByText("b2.13_24x64_Ls16")).toBeTruthy();
    expect(within(cosmonSection).getByText("2.13")).toBeTruthy();
    expect(
      within(cosmonSection).getByText("nersc-perlmutter:PROJECT"),
    ).toBeTruthy();
    expect(
      within(cosmonSection).getByText("olcf-frontier-sim:ARCHIVE"),
    ).toBeTruthy();
    expect(
      within(cosmonSection).getByText("olcf-frontier-sim:SCRATCH"),
    ).toBeTruthy();
  });

  it("surfaces retryable error state when operations fail to load and recovers on retry", async () => {
    let opAttempt = 0;
    vi.spyOn(globalThis, "fetch").mockImplementation(
      async (input: RequestInfo | URL) => {
        const url = getRequestUrl(input);
        if (url.startsWith("/api/v1/operations")) {
          opAttempt += 1;
          if (opAttempt === 1) {
            return mockJsonResponse(
              { detail: "Catalog service temporarily unavailable" },
              503,
            );
          }
          return mockJsonResponse({
            operations: INITIAL_OPERATIONS,
          } satisfies OperationsResponse);
        }
        return mockJsonResponse(INITIAL_DATASETS);
      },
    );

    render(<Jobs />);

    await waitFor(() => {
      expect(
        screen.getByText(/Catalog service temporarily unavailable/i),
      ).toBeTruthy();
    });

    fireEvent.click(screen.getByRole("button", { name: /retry connection/i }));

    await waitFor(() => {
      expect(screen.getByText("op-pm-run-002")).toBeTruthy();
    });
  });

  it("displays submission errors inside the confirmation modal and keeps the operation inspectable on HTTP 409 conflict", async () => {
    createStandardFetchMock({
      onSubmit: () =>
        mockJsonResponse(
          { detail: "Plan plan-pm-001 was already claimed by another session" },
          409,
        ),
    });

    render(<Jobs />);

    const pendingSection = await screen.findByRole("region", {
      name: "Pending Approval",
    });

    fireEvent.click(
      within(pendingSection).getByRole("button", { name: /approve & submit/i }),
    );

    const dialog = await screen.findByRole("dialog");
    fireEvent.click(
      within(dialog).getByRole("button", { name: /confirm & submit/i }),
    );

    await waitFor(() => {
      expect(
        within(dialog).getByText(
          /Plan plan-pm-001 was already claimed by another session/i,
        ),
      ).toBeTruthy();
    });

    // Closing modal leaves the operation visible without crashing
    fireEvent.click(within(dialog).getByRole("button", { name: /^cancel$/i }));
    await waitFor(() => {
      expect(screen.queryByRole("dialog")).toBeNull();
    });
    expect(within(pendingSection).getByText("1 PLANNED")).toBeTruthy();
  });

  it("keeps operations interactive when /api/v1/datasets fails and surfaces an inline dataset retry alert", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(
      async (input: RequestInfo | URL) => {
        const url = getRequestUrl(input);
        if (url.startsWith("/api/v1/operations")) {
          return mockJsonResponse({
            operations: INITIAL_OPERATIONS,
          } satisfies OperationsResponse);
        }
        return mockJsonResponse(
          { detail: "CoSMoN bridge read-only timeout" },
          500,
        );
      },
    );

    render(<Jobs />);

    const tableRegion = await screen.findByRole("region", {
      name: "Cross-Facility Operations",
    });
    expect(within(tableRegion).getByText("op-pm-run-002")).toBeTruthy();

    const cosmonSection = screen.getByRole("region", {
      name: "CoSMoN Perlmutter Ensembles",
    });
    expect(
      within(cosmonSection).getByText(/CoSMoN bridge read-only timeout/i),
    ).toBeTruthy();
  });

  it("surfaces an inline error alert when per-row Sync fails without corrupting row state", async () => {
    createStandardFetchMock({
      onSync: () =>
        mockJsonResponse({ detail: "IRI compute status returned 503" }, 503),
    });

    render(<Jobs />);
    await screen.findByRole("region", { name: "Cross-Facility Operations" });

    fireEvent.click(screen.getByRole("button", { name: "Sync op-pm-run-002" }));

    await waitFor(() => {
      expect(screen.getByRole("alert")).toBeTruthy();
      expect(
        screen.getByText(/IRI compute status returned 503/i),
      ).toBeTruthy();
    });

    const tableRegion = screen.getByRole("region", {
      name: "Cross-Facility Operations",
    });
    const row = within(tableRegion).getByText("op-pm-run-002").closest("tr");
    expect(within(row!).getByText("RUNNING")).toBeTruthy();
  });

  it("serializes optional filter query params in fetchOperations client helper", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValue(
        mockJsonResponse({ operations: [] } satisfies OperationsResponse),
      );

    await fetchOperations({
      site_id: "nersc-perlmutter",
      state: "PLANNED",
      dataset_id: "cosmon-ens-42",
    });

    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/operations?site_id=nersc-perlmutter&state=PLANNED&dataset_id=cosmon-ens-42",
      expect.objectContaining({ method: "GET" }),
    );
  });
});

describe("Workbench plugin registration for Slice 1", () => {
  it("registers both overview and jobs tab plugins and navigates to Jobs & IRI inside App", async () => {
    const pluginIds = workbenchPlugins.map((plugin) => plugin.id);
    expect(pluginIds).toContain("overview");
    expect(pluginIds).toContain("jobs");

    const jobsPlugin = workbenchPlugins.find((plugin) => plugin.id === "jobs");
    expect(jobsPlugin?.label).toBe("Jobs & IRI");
    expect(jobsPlugin?.subtitle).toBe("Plan, Approve & Orchestrate");

    createStandardFetchMock();

    render(<App />);

    const jobsTab = screen.getByRole("button", { name: /Jobs & IRI/i });
    fireEvent.click(jobsTab);

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "Pending Approval" }),
      ).toBeTruthy();
      expect(screen.getByText("Ensemble #42")).toBeTruthy();
    });
  });
});
