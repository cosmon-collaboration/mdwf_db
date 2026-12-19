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

export interface ValidationCheck {
  name: string;
  passed: boolean;
  observed: unknown;
  threshold: unknown;
  message: string;
}

export interface ValidationReport {
  validation_id: string;
  operation_id: string;
  dataset_id: string | null;
  passed: boolean;
  checks: ValidationCheck[];
  created_at: string;
}

export type OperationValidationState =
  | ValidationReport
  | (Pick<ValidationReport, "passed"> & Partial<ValidationReport>);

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
  validation: OperationValidationState | null;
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

export interface BenchmarkComparisonRow {
  benchmark_id: string;
  operation_id: string;
  site_id: string;
  build_id: string | null;
  code_name: string;
  problem_size: string;
  node_count: number;
  gpu_count: number;
  wall_seconds: number;
  throughput_gflops: number;
  time_to_solution_s: number;
  memory_hwm_gb: number;
  solver_iterations: number;
  params_used: Record<string, unknown>;
  metrics_json: Record<string, unknown>;
  recorded_at: string;
  speedup_vs_baseline: number;
  scope_key: string;
  validation_passed: boolean;
  validation_id: string | null;
}

export interface BenchmarksResponse {
  benchmarks: BenchmarkComparisonRow[];
}

export interface ListBenchmarksParams {
  code_name?: string;
  site_id?: string;
  limit?: number;
}

export type LogStream = "stdout" | "stderr" | "solver";

export type LogSeverity = "info" | "warn" | "error" | "fatal";

export interface LogEntryRecord {
  log_id: string;
  operation_id: string;
  site_id: string;
  stream: LogStream;
  error_class: string;
  severity: LogSeverity;
  summary: string;
  excerpt: string;
  suggested_fix: string;
  suggested_patch: Record<string, unknown>;
  created_at: string;
}

export interface DiagnoseLogsRequest {
  operation_id?: string;
  query?: string;
  error_class?: string;
  limit?: number;
}

export interface DiagnoseLogsResponse {
  diagnosis: LogEntryRecord | null;
  historical_matches: LogEntryRecord[];
  suggested_patch: Record<string, unknown>;
}

export interface ProposeOptimizationRequest {
  scope_key: string;
  site_id: string;
  pack_name: string;
  candidate_params: Record<string, unknown>;
  rationale: string;
  base_operation_id?: string | null;
}

export interface ParamDiffEntry {
  before: unknown;
  after: unknown;
}

export interface ProposeOptimizationResponse {
  diff: Record<string, ParamDiffEntry>;
  plan: JobPlan;
  operation: OperationRecord;
  rollback_version: number | null;
}

export interface PromoteDefaultsRequest {
  scope_key: string;
  operation_id: string;
  benchmark_id: string;
  rationale: string;
}

export interface DefaultsRecord {
  scope_key: string;
  version: number;
  is_active: boolean;
  params: Record<string, unknown>;
  source_benchmark_id: string;
  source_operation_id: string;
  source_validation_id: string;
  previous_version: number | null;
  rationale: string;
  promoted_at: string;
}

export interface PromoteDefaultsResponse {
  defaults: DefaultsRecord;
}

export type EventSource = "spool" | "mcp";

export interface EventRecord {
  event_id: string;
  source: EventSource;
  event_type: string;
  site_id: string | null;
  operation_id: string | null;
  payload: Record<string, unknown>;
  created_at: string;
}

export interface EventsResponse {
  events: EventRecord[];
}

export interface ListEventsParams {
  source?: EventSource;
  operation_id?: string;
  limit?: number;
}

export interface AmscPreflightCheck {
  name: string;
  passed: boolean;
  message: string;
}

export interface AmscValidatedBenchmark {
  benchmark_id: string;
  code_name: string;
  problem_size: string;
  node_count: number;
  gpu_count: number;
  throughput_gflops: number;
  time_to_solution_s: number;
  memory_hwm_gb: number;
  solver_iterations: number;
  sanitized_params: Record<string, unknown>;
  validation_id: string;
}

export interface AmscProvenanceSummary {
  software_versions: string[];
  build_fingerprints: string[];
  validated_operation_ids: string[];
}

export interface AmscPublicBundle {
  schema_standard: string;
  dataset_id: string;
  name: string;
  domain_scheme: string;
  pack_schema: string;
  compatibility_fingerprint: string;
  domain_metadata: Record<string, unknown>;
  public_locations: StorageLocation[];
  validated_benchmarks: AmscValidatedBenchmark[];
  provenance_summary: AmscProvenanceSummary;
  pre_flight_checks: AmscPreflightCheck[];
  redacted_fields: string[];
}

export interface PrivateDatasetSummary {
  dataset_id: string;
  name: string;
  workspace: string;
  visibility: DatasetVisibility;
  domain_scheme: string;
  pack_schema: string;
  compatibility_fingerprint: string;
  internal_paths: string[];
  accounts: string[];
  usernames: string[];
  locations: StorageLocation[];
  domain_metadata: Record<string, unknown>;
  operation_count: number;
  validated_operation_count: number;
}

export interface PublishPreviewResponse {
  private_summary: PrivateDatasetSummary;
  public_bundle: AmscPublicBundle;
  redacted_fields: string[];
  ready_to_publish: boolean;
}
