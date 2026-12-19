import type {
  BenchmarksResponse,
  DatasetsResponse,
  DiagnoseLogsRequest,
  DiagnoseLogsResponse,
  EventsResponse,
  HealthResponse,
  ListBenchmarksParams,
  ListDatasetsParams,
  ListEventsParams,
  ListOperationsParams,
  OperationsResponse,
  PlanJobRequest,
  PlanJobResponse,
  PromoteDefaultsRequest,
  PromoteDefaultsResponse,
  ProposeOptimizationRequest,
  ProposeOptimizationResponse,
  PublishPreviewResponse,
  SitesResponse,
  SubmitJobRequest,
  SubmitJobResponse,
  SyncOperationResponse,
} from "./types";

export class ApiError extends Error {
  readonly status: number;
  readonly url: string;
  readonly detail: string;

  constructor(status: number, url: string, detail: string) {
    super(detail ? `HTTP ${status}: ${detail}` : `HTTP ${status}`);
    this.name = "ApiError";
    this.status = status;
    this.url = url;
    this.detail = detail;
  }
}

function getApiBaseUrl(): string {
  const configured = import.meta.env.VITE_API_BASE_URL;
  if (typeof configured !== "string" || configured.trim().length === 0) {
    return "";
  }
  return configured.trim().replace(/\/+$/, "");
}

async function extractErrorDetail(response: Response): Promise<string> {
  try {
    const contentType = response.headers.get("content-type") ?? "";
    if (contentType.includes("application/json")) {
      const payload: unknown = await response.json();
      if (payload && typeof payload === "object") {
        const record = payload as Record<string, unknown>;
        if (typeof record.detail === "string" && record.detail.length > 0) {
          return record.detail;
        }
        if (Array.isArray(record.detail) && record.detail.length > 0) {
          const messages = record.detail
            .map((entry) => {
              if (
                entry &&
                typeof entry === "object" &&
                typeof (entry as Record<string, unknown>).msg === "string"
              ) {
                return (entry as Record<string, unknown>).msg as string;
              }
              return null;
            })
            .filter((msg): msg is string => msg !== null);
          if (messages.length > 0) {
            return messages.join("; ");
          }
        }
        if (typeof record.message === "string" && record.message.length > 0) {
          return record.message;
        }
      }
    }
    const text = await response.text();
    if (text.trim().length > 0) {
      return text.trim().slice(0, 240);
    }
  } catch {
    // Fall back to HTTP status text when response body cannot be parsed.
  }
  return response.statusText || "Request failed";
}

interface RequestOptions {
  method?: "GET" | "POST";
  body?: unknown;
  signal?: AbortSignal;
}

async function requestJson<T>(
  path: string,
  options?: RequestOptions,
): Promise<T> {
  const method = options?.method ?? "GET";
  const url = `${getApiBaseUrl()}${path}`;
  const headers: Record<string, string> = {
    Accept: "application/json",
  };
  const init: RequestInit = {
    method,
    headers,
    signal: options?.signal,
  };
  if (options?.body !== undefined) {
    headers["Content-Type"] = "application/json";
    init.body = JSON.stringify(options.body);
  }

  const response = await fetch(url, init);

  if (!response.ok) {
    const detail = await extractErrorDetail(response);
    throw new ApiError(response.status, url, detail);
  }

  return (await response.json()) as T;
}

function appendQueryParams(
  basePath: string,
  params: Record<string, string | number | boolean | undefined>,
): string {
  const searchParams = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined) {
      continue;
    }
    if (typeof value === "boolean") {
      searchParams.set(key, value ? "true" : "false");
    } else if (typeof value === "number") {
      if (Number.isFinite(value)) {
        searchParams.set(key, String(value));
      }
    } else if (value.length > 0) {
      searchParams.set(key, value);
    }
  }
  const query = searchParams.toString();
  return query.length > 0 ? `${basePath}?${query}` : basePath;
}

export function fetchHealth(signal?: AbortSignal): Promise<HealthResponse> {
  return requestJson<HealthResponse>("/api/v1/health", { signal });
}

export function fetchSites(signal?: AbortSignal): Promise<SitesResponse> {
  return requestJson<SitesResponse>("/api/v1/sites", { signal });
}

export function fetchDatasets(
  params?: ListDatasetsParams,
  signal?: AbortSignal,
): Promise<DatasetsResponse> {
  const path = appendQueryParams("/api/v1/datasets", {
    include_cosmon: params?.include_cosmon ?? true,
    workspace: params?.workspace,
    site_id: params?.site_id,
  });
  return requestJson<DatasetsResponse>(path, { signal });
}

export function fetchOperations(
  params?: ListOperationsParams,
  signal?: AbortSignal,
): Promise<OperationsResponse> {
  const path = appendQueryParams("/api/v1/operations", {
    site_id: params?.site_id,
    state: params?.state,
    dataset_id: params?.dataset_id,
  });
  return requestJson<OperationsResponse>(path, { signal });
}

export function planJob(
  request: PlanJobRequest,
  signal?: AbortSignal,
): Promise<PlanJobResponse> {
  return requestJson<PlanJobResponse>("/api/v1/jobs/plan", {
    method: "POST",
    body: request,
    signal,
  });
}

export function submitJob(
  request: SubmitJobRequest,
  signal?: AbortSignal,
): Promise<SubmitJobResponse> {
  return requestJson<SubmitJobResponse>("/api/v1/jobs/submit", {
    method: "POST",
    body: request,
    signal,
  });
}

export function syncOperation(
  operationId: string,
  signal?: AbortSignal,
): Promise<SyncOperationResponse> {
  const encodedId = encodeURIComponent(operationId);
  return requestJson<SyncOperationResponse>(`/api/v1/jobs/${encodedId}/sync`, {
    method: "POST",
    signal,
  });
}

export function fetchBenchmarks(
  params?: ListBenchmarksParams,
  signal?: AbortSignal,
): Promise<BenchmarksResponse> {
  const path = appendQueryParams("/api/v1/benchmarks", {
    code_name: params?.code_name,
    site_id: params?.site_id,
    limit: params?.limit,
  });
  return requestJson<BenchmarksResponse>(path, { signal });
}

export function diagnoseLogs(
  request: DiagnoseLogsRequest,
  signal?: AbortSignal,
): Promise<DiagnoseLogsResponse> {
  return requestJson<DiagnoseLogsResponse>("/api/v1/logs/diagnose", {
    method: "POST",
    body: request,
    signal,
  });
}

export function proposeOptimization(
  request: ProposeOptimizationRequest,
  signal?: AbortSignal,
): Promise<ProposeOptimizationResponse> {
  return requestJson<ProposeOptimizationResponse>("/api/v1/optimize/propose", {
    method: "POST",
    body: request,
    signal,
  });
}

export function promoteDefaults(
  request: PromoteDefaultsRequest,
  signal?: AbortSignal,
): Promise<PromoteDefaultsResponse> {
  return requestJson<PromoteDefaultsResponse>("/api/v1/defaults/promote", {
    method: "POST",
    body: request,
    signal,
  });
}

export function fetchEvents(
  params?: ListEventsParams,
  signal?: AbortSignal,
): Promise<EventsResponse> {
  const path = appendQueryParams("/api/v1/events", {
    source: params?.source,
    operation_id: params?.operation_id,
    limit: params?.limit,
  });
  return requestJson<EventsResponse>(path, { signal });
}

export function fetchPublishPreview(
  datasetId: string,
  signal?: AbortSignal,
): Promise<PublishPreviewResponse> {
  const encodedId = encodeURIComponent(datasetId);
  return requestJson<PublishPreviewResponse>(
    `/api/v1/datasets/${encodedId}/publish-preview`,
    { signal },
  );
}

export const apiClient = {
  fetchHealth,
  fetchSites,
  fetchDatasets,
  fetchOperations,
  planJob,
  submitJob,
  syncOperation,
  fetchBenchmarks,
  diagnoseLogs,
  proposeOptimization,
  promoteDefaults,
  fetchEvents,
  fetchPublishPreview,
};
