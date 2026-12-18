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

export type StorageTier =
  | "SCRATCH"
  | "PROJECT"
  | "ARCHIVE"
  | "OBJECT"
  | "AMSC_PUBLIC";

export type StorageAccessMode = "rw" | "ro";

export interface StorageLocation {
  site_id: string;
  tier: StorageTier;
  uri: string;
  root_relative_path: string;
  access_mode: StorageAccessMode;
  is_primary: boolean;
}

export type DatasetVisibility = "private" | "collaboration" | "public";

export interface DatasetRecord {
  dataset_id: string;
  workspace: string;
  domain_scheme: string;
  pack_schema: string;
  visibility: DatasetVisibility;
  compatibility_fingerprint: string;
  domain_metadata: Record<string, unknown>;
  locations: StorageLocation[];
  legacy_ensemble_id: number | null;
}

export interface DatasetsResponse {
  datasets: DatasetRecord[];
}

export type JobState =
  | "PLANNED"
  | "PENDING"
  | "QUEUED"
  | "RUNNING"
  | "COMPLETING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "TIMEOUT"
  | "UNKNOWN";

export interface ResourceRequest {
  nodes: number;
  gpus_per_node: number;
  cpus_per_task: number;
  walltime_minutes: number;
  queue_or_qos: string;
  account: string;
  constraint: string | null;
}

export interface CanonicalJobSpec {
  job_kind: string;
  pack_name: string;
  site_id: string;
  resource_id: string | null;
  dataset_id: string | null;
  build_id: string | null;
  executable: string;
  arguments: string[];
  working_dir: string;
  environment: Record<string, string>;
  resources: ResourceRequest;
  stdout_path: string;
  stderr_path: string;
  spool_dir: string;
  metadata: Record<string, unknown>;
}

export type StageItemKind = "input" | "script" | "manifest" | "source";

export interface StageItem {
  relative_path: string;
  content_base64: string;
  sha256: string;
  byte_size: number;
  mode: string;
  kind: StageItemKind;
}

export interface StagingPlan {
  site_id: string;
  target_location: StorageLocation;
  small_files: StageItem[];
}

export interface JobPlan {
  plan_id: string;
  operation_id: string;
  site_id: string;
  pack_name: string;
  spec: CanonicalJobSpec;
  staging_plan: StagingPlan;
  idempotency_key: string;
  compatibility_ok: boolean;
  compatibility_notes: string[];
  created_at: string;
}

export interface OperationRecord {
  operation_id: string;
  site_id: string;
  resource_id: string | null;
  facility_job_id: string | null;
  idempotency_key: string;
  dataset_id: string | null;
  build_id: string | null;
  job_kind: string;
  pack_name: string;
  state: JobState;
  plan: JobPlan | null;
  validation: Record<string, unknown> | null;
  diagnosis_id: string | null;
  result_summary: Record<string, unknown>;
  error: string | null;
  submitted_at: string | null;
  updated_at: string;
}

export interface OperationsResponse {
  operations: OperationRecord[];
}

export interface ListDatasetsParams {
  include_cosmon?: boolean;
  workspace?: string;
  site_id?: string;
}

export interface ListOperationsParams {
  site_id?: string;
  state?: JobState;
  dataset_id?: string;
}

export interface PlanJobRequest {
  pack_name: string;
  site_id: string;
  params: Record<string, unknown>;
  dataset_id?: string | null;
  build_id?: string | null;
}

export interface PlanJobResponse {
  plan: JobPlan;
  operation: OperationRecord;
}

export interface SubmitJobRequest {
  plan_id: string;
  confirm: true;
}

export interface SubmitJobResponse {
  operation: OperationRecord;
}

export interface SyncOperationResponse {
  operation: OperationRecord;
}
