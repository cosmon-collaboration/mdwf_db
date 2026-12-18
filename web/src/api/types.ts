/**
 * Canonical snake_case API contracts matching MDWFutils/cfo/outpost_api.py
 * and docs/cfo/architecture-spec.md verbatim.
 */

export type ResourceState = "up" | "degraded" | "down" | "unknown";

export type AuthProvider = "globus_env" | "bearer_env" | "none";

export interface HealthResponse {
  status: string;
  backend: string;
  site_count: number;
}

export interface SiteProfile {
  site_id: string;
  facility_name: string;
  iri_base_url: string;
  default_resource_id: string;
  auth_provider: AuthProvider;
  auth_token_env?: string | null;
  globus_scope?: string | null;
  storage_roots: Record<string, string>;
  toolchain_defaults: Record<string, unknown>;
  capabilities: string[];
}

export interface ResourceStatus {
  site_id: string;
  resource_id: string;
  state: ResourceState;
  incidents: string[];
  observed_at: string;
}

export interface AllocationSnapshot {
  site_id: string;
  project_id: string;
  balance_hours: number | null;
  allocated_hours: number | null;
  used_hours: number | null;
  unit: string;
  observed_at: string;
}

export interface SiteSummary {
  profile: SiteProfile;
  status: ResourceStatus;
  allocations: AllocationSnapshot[];
  active_operations: number;
  error?: string | null;
}

export interface SitesResponse {
  sites: SiteSummary[];
}
