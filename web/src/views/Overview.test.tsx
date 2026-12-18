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
import type { HealthResponse, SitesResponse } from "../api/types";
import { workbenchPlugins } from "../plugins";
import { Overview } from "./Overview";

const DUAL_SITE_PAYLOAD: SitesResponse = {
  sites: [
    {
      profile: {
        site_id: "nersc-perlmutter",
        facility_name: "NERSC Perlmutter",
        iri_base_url: "https://api.iri.nersc.gov",
        default_resource_id: "perlmutter-gpu",
        auth_provider: "globus_env",
        auth_token_env: "CFO_GLOBUS_TOKEN_NERSC",
        globus_scope:
          "https://auth.globus.org/scopes/ed3e577d-f7f3-4639-b96e-ff5a8445d699/iri_api",
        storage_roots: {
          project: "/global/cfs/cdirs/m2986",
          scratch: "/pscratch/sd/cosmon",
        },
        toolchain_defaults: {
          gpu_arch: "NVIDIA A100-SXM4",
          compiler_wrapper: "CC",
          mpi_launcher: "srun",
        },
        capabilities: ["status", "account", "compute", "filesystem", "task"],
      },
      status: {
        site_id: "nersc-perlmutter",
        resource_id: "perlmutter-gpu",
        state: "up",
        incidents: [],
        observed_at: "2027-01-04T18:30:00Z",
      },
      allocations: [
        {
          site_id: "nersc-perlmutter",
          project_id: "m2986_g",
          allocated_hours: 12000,
          used_hours: 4200,
          balance_hours: 7800,
          unit: "gpu_node_hours",
          observed_at: "2027-01-04T18:30:00Z",
        },
      ],
      active_operations: 3,
      error: null,
    },
    {
      profile: {
        site_id: "olcf-frontier-sim",
        facility_name: "OLCF Frontier (Simulated)",
        iri_base_url: "http://frontier-mock:8101",
        default_resource_id: "frontier-gpu",
        auth_provider: "none",
        auth_token_env: null,
        globus_scope: null,
        storage_roots: {
          project: "/lustre/orion/lgt104/proj-shared",
          scratch: "/lustre/orion/lgt104/scratch",
        },
        toolchain_defaults: {
          gpu_arch: "AMD MI250X",
          compiler_wrapper: "hipcc",
          mpi_launcher: "srun",
        },
        capabilities: ["status", "account"],
      },
      status: {
        site_id: "olcf-frontier-sim",
        resource_id: "frontier-gpu",
        state: "degraded",
        incidents: [
          "Scheduled Slingshot interconnect firmware rolling check on cabinets 14-18",
        ],
        observed_at: "2027-01-04T18:30:05Z",
      },
      allocations: [
        {
          site_id: "olcf-frontier-sim",
          project_id: "lgt104",
          allocated_hours: 20000,
          used_hours: 16400,
          balance_hours: 3600,
          unit: "gpu_node_hours",
          observed_at: "2027-01-04T18:30:05Z",
        },
      ],
      active_operations: 1,
      error: null,
    },
  ],
};

const HEALTH_PAYLOAD: HealthResponse = {
  status: "ok",
  backend: "fake",
  site_count: 2,
};

function mockJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Overview view", () => {
  it("renders dual-site Perlmutter and Frontier cards with status, IRI v2 badges, allocations, and incidents", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValue(mockJsonResponse(DUAL_SITE_PAYLOAD));

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByText("NERSC Perlmutter")).toBeTruthy();
      expect(screen.getByText("OLCF Frontier (Simulated)")).toBeTruthy();
    });

    expect(fetchSpy).toHaveBeenCalledWith(
      "/api/v1/sites",
      expect.objectContaining({ method: "GET" }),
    );

    // Status pills & IRI v2 badges
    expect(screen.getByText("up")).toBeTruthy();
    expect(screen.getByText("degraded")).toBeTruthy();
    expect(screen.getAllByText("IRI v2").length).toBeGreaterThanOrEqual(2);

    // Allocations: project IDs, used/allocated, remaining balance, progressbars
    expect(screen.getByText("m2986_g")).toBeTruthy();
    expect(screen.getByText("4,200 / 12,000")).toBeTruthy();
    expect(screen.getByText("7,800")).toBeTruthy();

    expect(screen.getByText("lgt104")).toBeTruthy();
    expect(screen.getByText("16,400 / 20,000")).toBeTruthy();
    expect(screen.getByText("3,600")).toBeTruthy();

    const progressBars = screen.getAllByRole("progressbar");
    expect(progressBars).toHaveLength(2);
    expect(progressBars[0]?.getAttribute("aria-valuenow")).toBe("35");
    expect(progressBars[1]?.getAttribute("aria-valuenow")).toBe("82");

    // Incident callout vs clear state
    expect(
      screen.getByText(/Slingshot interconnect firmware rolling check/i),
    ).toBeTruthy();
    expect(
      screen.getByText(/No active facility incidents reported/i),
    ).toBeTruthy();
  });

  it("renders unreachable site error note gracefully without crashing sibling sites", async () => {
    const partialPayload: SitesResponse = {
      sites: [
        DUAL_SITE_PAYLOAD.sites[0]!,
        {
          ...DUAL_SITE_PAYLOAD.sites[1]!,
          status: {
            site_id: "olcf-frontier-sim",
            resource_id: "frontier-gpu",
            state: "unknown",
            incidents: [],
            observed_at: "2027-01-04T18:35:00Z",
          },
          allocations: [],
          active_operations: 0,
          error: "IRI status endpoint timed out after 3 retries",
        },
      ],
    };

    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      mockJsonResponse(partialPayload),
    );

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByText("NERSC Perlmutter")).toBeTruthy();
      expect(screen.getByText("unknown")).toBeTruthy();
    });

    expect(
      screen.getByText("IRI status endpoint timed out after 3 retries"),
    ).toBeTruthy();
    expect(
      screen.getByText(/No project allocations reported for this facility/i),
    ).toBeTruthy();
  });

  it("re-fetches site snapshots when manual Refresh is clicked", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(mockJsonResponse(DUAL_SITE_PAYLOAD))
      .mockResolvedValueOnce(
        mockJsonResponse({
          sites: [
            {
              ...DUAL_SITE_PAYLOAD.sites[0]!,
              active_operations: 7,
            },
            DUAL_SITE_PAYLOAD.sites[1]!,
          ],
        } satisfies SitesResponse),
      );

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByText("NERSC Perlmutter")).toBeTruthy();
    });
    expect(fetchSpy).toHaveBeenCalledTimes(1);

    fireEvent.click(screen.getByRole("button", { name: /refresh/i }));

    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledTimes(2);
      const perlmutterCard = screen.getByRole("article", {
        name: "NERSC Perlmutter",
      });
      expect(within(perlmutterCard).getByText("7")).toBeTruthy();
    });
  });

  it("renders error banner and retries when /api/v1/sites returns an error", async () => {
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValueOnce(
        mockJsonResponse({ detail: "Catalog backend unreachable" }, 503),
      )
      .mockResolvedValueOnce(mockJsonResponse(DUAL_SITE_PAYLOAD));

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByRole("alert")).toBeTruthy();
      expect(screen.getByText(/Catalog backend unreachable/i)).toBeTruthy();
    });

    fireEvent.click(screen.getByRole("button", { name: /retry connection/i }));

    await waitFor(() => {
      expect(fetchSpy).toHaveBeenCalledTimes(2);
      expect(screen.getByText("NERSC Perlmutter")).toBeTruthy();
    });
  });

  it("renders clean empty state when no facilities are configured", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      mockJsonResponse({ sites: [] } satisfies SitesResponse),
    );

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByText(/No DOE facilities registered/i)).toBeTruthy();
    });
  });

  it("does not sum incompatible allocation units into a misleading fleet aggregate", async () => {
    const mixedUnitsPayload: SitesResponse = {
      sites: [
        DUAL_SITE_PAYLOAD.sites[0]!,
        {
          ...DUAL_SITE_PAYLOAD.sites[1]!,
          allocations: [
            {
              ...DUAL_SITE_PAYLOAD.sites[1]!.allocations[0]!,
              unit: "cpu_core_hours",
            },
          ],
        },
      ],
    };

    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      mockJsonResponse(mixedUnitsPayload),
    );

    render(<Overview />);

    await waitFor(() => {
      expect(screen.getByText("Mixed units")).toBeTruthy();
      expect(screen.getByText("Per-site")).toBeTruthy();
      expect(screen.getByText(/Incompatible units not summed/i)).toBeTruthy();
    });
    expect(screen.queryByText("11,400")).toBeNull();
  });
});

describe("Workbench plugin registry and shell", () => {
  it("registers the overview tab plugin and displays API health metadata in App", async () => {
    expect(workbenchPlugins.map((plugin) => plugin.id)).toContain("overview");

    vi.spyOn(globalThis, "fetch").mockImplementation((input: RequestInfo | URL) => {
      const url =
        typeof input === "string"
          ? input
          : input instanceof Request
            ? input.url
            : input.toString();
      if (url.endsWith("/api/v1/health")) {
        return Promise.resolve(mockJsonResponse(HEALTH_PAYLOAD));
      }
      return Promise.resolve(mockJsonResponse(DUAL_SITE_PAYLOAD));
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText("CFO Workbench")).toBeTruthy();
      expect(screen.getByText("NERSC Perlmutter")).toBeTruthy();
      expect(screen.getByText("fake")).toBeTruthy();
    });
  });
});
