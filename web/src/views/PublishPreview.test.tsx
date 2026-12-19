import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import { fetchPublishPreview } from "../api/client";
import type {
  DatasetRecord,
  DatasetsResponse,
  HealthResponse,
  PublishPreviewResponse,
  SitesResponse,
} from "../api/types";
import { workbenchPlugins } from "../plugins";
import { PublishPreview } from "./PublishPreview";

const DATASETS: DatasetRecord[] = [
  {
    dataset_id: "ds-legacy-01", workspace: "archive", domain_scheme: "lattice.qcd",
    pack_schema: "legacy.dwf", visibility: "private", compatibility_fingerprint: "fp-legacy-01",
    domain_metadata: { volume: "16.16.16.32" }, locations: [], legacy_ensemble_id: 7,
  },
  {
    dataset_id: "cosmon-ens-42", workspace: "cosmon", domain_scheme: "lattice.qcd",
    pack_schema: "cosmon.mobius_dwf", visibility: "collaboration",
    compatibility_fingerprint: "fp-mobius-24x64-b213",
    domain_metadata: { nickname: "b2.13_24x64_Ls16", beta: 2.13, Ls: 16 },
    locations: [{
      site_id: "nersc-perlmutter", tier: "PROJECT",
      uri: "file:///global/cfs/cdirs/m2986/cosmon/ens42",
      root_relative_path: "cosmon/ens42", access_mode: "ro", is_primary: true,
    }],
    legacy_ensemble_id: 42,
  },
  {
    dataset_id: "ds-unvalidated-02", workspace: "usqcd-ldrd", domain_scheme: "lattice.qcd",
    pack_schema: "cfo.hisq_benchmark", visibility: "private",
    compatibility_fingerprint: "fp-hisq-32x64",
    domain_metadata: { volume: "32.32.32.64" }, locations: [], legacy_ensemble_id: null,
  },
];

const REDACTED_KEYS = [
  "internal_paths", "accounts", "usernames", "locations[0].uri", "domain_metadata.private_notes",
];

const READY_PREVIEW: PublishPreviewResponse = {
  private_summary: {
    dataset_id: "cosmon-ens-42",
    name: "CoSMoN b2.13 24x64 Mobius DWF",
    workspace: "cosmon",
    visibility: "collaboration",
    domain_scheme: "lattice.qcd",
    pack_schema: "cosmon.mobius_dwf",
    compatibility_fingerprint: "fp-mobius-24x64-b213",
    internal_paths: [
      "/global/cfs/cdirs/m2986/cosmon/ens42",
      "/pscratch/sd/s/secret_user/cfo/ens42",
      "hpss:/home/m/m2986/archive/ens42",
    ],
    accounts: ["m2986", "m2986_g"],
    usernames: ["secret_user"],
    locations: [
      {
        site_id: "nersc-perlmutter",
        tier: "PROJECT",
        uri: "file:///global/cfs/cdirs/m2986/cosmon/ens42",
        root_relative_path: "cosmon/ens42",
        access_mode: "ro",
        is_primary: true,
      },
      {
        site_id: "nersc-perlmutter",
        tier: "ARCHIVE",
        uri: "hpss:/home/m/m2986/archive/ens42",
        root_relative_path: "archive/ens42",
        access_mode: "ro",
        is_primary: false,
      },
    ],
    domain_metadata: { beta: 2.13, Ls: 16, private_notes: "owned by secret_user under m2986" },
    operation_count: 3,
    validated_operation_count: 2,
  },
  public_bundle: {
    schema_standard: "amsc-ildg-2.0-preview",
    dataset_id: "cosmon-ens-42",
    name: "CoSMoN b2.13 24x64 Mobius DWF",
    domain_scheme: "lattice.qcd",
    pack_schema: "cosmon.mobius_dwf",
    compatibility_fingerprint: "fp-mobius-24x64-b213",
    domain_metadata: { beta: 2.13, Ls: 16 },
    public_locations: [],
    validated_benchmarks: [
      {
        benchmark_id: "bench-pm-opt-002",
        code_name: "grid",
        problem_size: "24.24.24.64",
        node_count: 2,
        gpu_count: 8,
        throughput_gflops: 1680.4,
        time_to_solution_s: 142.3,
        memory_hwm_gb: 29.4,
        solver_iterations: 412,
        sanitized_params: { ogeom: "1.2.2.2", rhs_batch: 8, precision: "mixed" },
        validation_id: "val-pm-002",
      },
    ],
    provenance_summary: {
      software_versions: ["grid-0.8.2-cuda12"],
      build_fingerprints: ["fp-build-grid-a100-01"],
      validated_operation_ids: ["op-pm-002"],
    },
    pre_flight_checks: [
      { name: "passing_validation_report", passed: true, message: "Passing ValidationReport attached." },
      { name: "private_identifier_redaction", passed: true, message: "Zero private facility identifiers remain." },
    ],
    redacted_fields: REDACTED_KEYS,
  },
  redacted_fields: REDACTED_KEYS,
  ready_to_publish: true,
};

const BLOCKED_PREVIEW: PublishPreviewResponse = {
  private_summary: {
    dataset_id: "ds-unvalidated-02",
    name: "Frontier HISQ Unvalidated Draft",
    workspace: "usqcd-ldrd",
    visibility: "private",
    domain_scheme: "lattice.qcd",
    pack_schema: "cfo.hisq_benchmark",
    compatibility_fingerprint: "fp-hisq-32x64",
    internal_paths: ["/lustre/orion/lgt104/scratch/draft_user/hisq"],
    accounts: ["lgt104"],
    usernames: ["draft_user"],
    locations: [],
    domain_metadata: { volume: "32.32.32.64" },
    operation_count: 1,
    validated_operation_count: 0,
  },
  public_bundle: {
    schema_standard: "amsc-ildg-2.0-preview",
    dataset_id: "ds-unvalidated-02",
    name: "Frontier HISQ Unvalidated Draft",
    domain_scheme: "lattice.qcd",
    pack_schema: "cfo.hisq_benchmark",
    compatibility_fingerprint: "fp-hisq-32x64",
    domain_metadata: { volume: "32.32.32.64" },
    public_locations: [],
    validated_benchmarks: [],
    provenance_summary: { software_versions: [], build_fingerprints: [], validated_operation_ids: [] },
    pre_flight_checks: [
      { name: "passing_validation_report", passed: false, message: "No passing ValidationReport found for this dataset." },
    ],
    redacted_fields: ["internal_paths", "accounts", "usernames"],
  },
  redacted_fields: ["internal_paths", "accounts", "usernames"],
  ready_to_publish: false,
};

const HEALTH: HealthResponse = { status: "ok", backend: "fake", site_count: 2 };
const EMPTY_SITES: SitesResponse = { sites: [] };

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function getUrl(input: RequestInfo | URL): string {
  if (typeof input === "string") return input;
  return input instanceof Request ? input.url : input.toString();
}

function createFetchMock(previews?: Record<string, PublishPreviewResponse>) {
  const map = previews ?? { "cosmon-ens-42": READY_PREVIEW, "ds-unvalidated-02": BLOCKED_PREVIEW };
  return vi.spyOn(globalThis, "fetch").mockImplementation(async (input: RequestInfo | URL) => {
    const url = getUrl(input);
    if (url.startsWith("/api/v1/datasets") && url.includes("/publish-preview")) {
      const match = url.match(/\/api\/v1\/datasets\/([^/]+)\/publish-preview/);
      const datasetId = match?.[1] ? decodeURIComponent(match[1]) : "";
      if (datasetId in map) return jsonResponse(map[datasetId]);
      return jsonResponse({ detail: `Unknown dataset ${datasetId}` }, 404);
    }
    if (url.startsWith("/api/v1/datasets")) {
      return jsonResponse({ datasets: DATASETS } satisfies DatasetsResponse);
    }
    if (url === "/api/v1/health") return jsonResponse(HEALTH);
    if (url === "/api/v1/sites") return jsonResponse(EMPTY_SITES);
    return jsonResponse({ detail: `Unhandled ${url}` }, 404);
  });
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  window.history.replaceState(null, "", "/");
});

describe("PublishPreview view (Slice 3 View 5)", () => {
  it("loads datasets, auto-selects CoSMoN collaboration dataset, and renders side-by-side private vs redacted public panels with zero leaks", async () => {
    const fetchSpy = createFetchMock();
    render(<PublishPreview />);

    const banner = await screen.findByRole("region", { name: "Publish Pre-flight Readiness" });
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/datasets?include_cosmon=true",
      expect.objectContaining({ method: "GET" }),
    );
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/datasets/cosmon-ens-42/publish-preview",
      expect.objectContaining({ method: "GET" }),
    );

    expect(within(banner).getByText("READY TO PUBLISH")).toBeTruthy();
    expect(within(banner).getByText("2/2 checks passed")).toBeTruthy();
    expect(within(banner).getByText("5 redacted fields stripped")).toBeTruthy();
    expect(screen.getByRole("note", { name: "Offline preview notice" })).toBeTruthy();

    const privatePanel = screen.getByRole("region", { name: "Private Collaboration Record" });
    expect(within(privatePanel).getByText("/global/cfs/cdirs/m2986/cosmon/ens42")).toBeTruthy();
    expect(within(privatePanel).getByText("/pscratch/sd/s/secret_user/cfo/ens42")).toBeTruthy();
    expect(within(privatePanel).getAllByText("hpss:/home/m/m2986/archive/ens42").length).toBeGreaterThanOrEqual(1);
    expect(within(privatePanel).getByText("m2986")).toBeTruthy();
    expect(within(privatePanel).getByText("secret_user")).toBeTruthy();

    const publicPanel = screen.getByRole("region", { name: "Redacted AmSC Public Bundle" });
    expect(within(publicPanel).getByText("amsc-ildg-2.0-preview")).toBeTruthy();
    expect(within(publicPanel).getByText("locations[0].uri")).toBeTruthy();
    expect(within(publicPanel).getByText("domain_metadata.private_notes")).toBeTruthy();
    expect(within(publicPanel).getByText("bench-pm-opt-002")).toBeTruthy();
    expect(within(publicPanel).getByText("VALIDATED · val-pm-002")).toBeTruthy();
    expect(within(publicPanel).getByText("1680.4 GF/s")).toBeTruthy();
    expect(within(publicPanel).getByText("grid-0.8.2-cuda12")).toBeTruthy();

    const jsonText = within(publicPanel).getByLabelText("Public bundle JSON preview").textContent ?? "";
    expect(jsonText).toContain("amsc-ildg-2.0-preview");
    expect(jsonText).not.toContain("/global/cfs");
    expect(jsonText).not.toContain("/pscratch");
    expect(jsonText).not.toContain("hpss:");
    expect(jsonText).not.toContain("m2986");
    expect(jsonText).not.toContain("secret_user");
  });

  it("renders Blocked pre-flight state when switching to a dataset without a passing validation report", async () => {
    const fetchSpy = createFetchMock();
    render(<PublishPreview />);
    await screen.findByRole("region", { name: "Publish Pre-flight Readiness" });

    fireEvent.change(screen.getByLabelText("Select dataset"), {
      target: { value: "ds-unvalidated-02" },
    });

    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledWith(
        "/api/v1/datasets/ds-unvalidated-02/publish-preview",
        expect.objectContaining({ method: "GET" }),
      );
    });

    const banner = screen.getByRole("region", { name: "Publish Pre-flight Readiness" });
    await waitFor(() => expect(within(banner).getByText("BLOCKED")).toBeTruthy());
    expect(within(banner).getByText("FAIL")).toBeTruthy();
    expect(within(banner).getByText(/No passing ValidationReport found/i)).toBeTruthy();
    expect(within(banner).getByText("0/1 checks passed")).toBeTruthy();
  });

  it("copies serialized public_bundle JSON on Copy JSON click and shows Copied JSON confirmation", async () => {
    createFetchMock();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });

    render(<PublishPreview />);
    const publicPanel = await screen.findByRole("region", { name: "Redacted AmSC Public Bundle" });

    fireEvent.click(within(publicPanel).getByRole("button", { name: "Copy JSON" }));

    await waitFor(() => {
      expect(writeText).toHaveBeenCalledWith(JSON.stringify(READY_PREVIEW.public_bundle, null, 2));
      expect(within(publicPanel).getByRole("button", { name: "Copied JSON" })).toBeTruthy();
    });
  });

  it("URL-encodes dataset IDs in fetchPublishPreview and registers the 5th publish plugin in App", async () => {
    const fetchSpy = createFetchMock({ "cosmon/ens 42": READY_PREVIEW });
    await fetchPublishPreview("cosmon/ens 42");
    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/datasets/cosmon%2Fens%2042/publish-preview",
      expect.objectContaining({ method: "GET" }),
    );

    const plugin = workbenchPlugins.find((p) => p.id === "publish");
    expect(plugin?.label).toBe("Publish Preview");
    expect(plugin?.subtitle).toBe("Private-to-AmSC / ILDG 2.0");
    expect(plugin?.badge).toBe("AmSC");

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: /Publish Preview/i }));

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "Private-to-AmSC / ILDG 2.0 Publish Preview" }),
      ).toBeTruthy();
    });
  });
});
