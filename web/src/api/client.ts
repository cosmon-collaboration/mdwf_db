import type { HealthResponse, SitesResponse } from "./types";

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

async function requestJson<T>(path: string, signal?: AbortSignal): Promise<T> {
  const url = `${getApiBaseUrl()}${path}`;
  const response = await fetch(url, {
    method: "GET",
    headers: {
      Accept: "application/json",
    },
    signal,
  });

  if (!response.ok) {
    const detail = await extractErrorDetail(response);
    throw new ApiError(response.status, url, detail);
  }

  return (await response.json()) as T;
}

export function fetchHealth(signal?: AbortSignal): Promise<HealthResponse> {
  return requestJson<HealthResponse>("/api/v1/health", signal);
}

export function fetchSites(signal?: AbortSignal): Promise<SitesResponse> {
  return requestJson<SitesResponse>("/api/v1/sites", signal);
}

export const apiClient = {
  fetchHealth,
  fetchSites,
};
