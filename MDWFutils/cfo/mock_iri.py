"""In-repo mock DOE IRI Facility API v2 FastAPI server."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import posixpath
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

from .storage import MAX_IRI_STAGE_BYTES


def _default_site_data(site_id: str, resource_id: str) -> dict[str, Any]:
    if "frontier" in site_id.lower() or "frontier" in resource_id.lower():
        return {
            "facility": "OLCF",
            "resource_name": "OLCF Frontier",
            "projects": [
                {
                    "project_id": "lgt104",
                    "name": "USQCD Lattice QCD (Frontier)",
                    "allocated_hours": 80000.0,
                    "used_hours": 18500.0,
                    "balance_hours": 61500.0,
                    "unit": "gpu_node_hours",
                }
            ],
        }
    return {
        "facility": "NERSC",
        "resource_name": "NERSC Perlmutter",
        "projects": [
            {
                "project_id": "m2986",
                "name": "CoSMoN Lattice QCD",
                "allocated_hours": 120000.0,
                "used_hours": 43250.0,
                "balance_hours": 76750.0,
                "unit": "gpu_node_hours",
            }
        ],
    }


def _canonical_body_hash(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _norm_virtual_path(raw_path: str) -> str:
    norm = posixpath.normpath(raw_path.strip() or "/")
    if not norm.startswith("/"):
        norm = "/" + norm
    return norm


def create_mock_iri_app(
    site_id: str,
    resource_id: str,
    *,
    require_auth: bool = False,
    expected_token: str = "mock-token",
    initial_state: str = "up",
    incidents: Optional[list[str]] = None,
    root_dir: Optional[Path] = None,
    auto_complete_after_polls: int = 1,
) -> FastAPI:
    """Create a FastAPI ASGI app implementing IRI v2 status, account, compute, filesystem, and tasks."""
    app = FastAPI(title=f"Mock IRI v2 ({site_id})", version="2.0.0-mock")
    seed = _default_site_data(site_id, resource_id)
    projects_by_id = {proj["project_id"]: proj for proj in seed["projects"]}
    active_incidents = list(incidents or [])

    jobs: dict[str, dict[str, Any]] = {}
    idempotency_store: dict[str, tuple[str, dict[str, Any]]] = {}
    tasks: dict[str, dict[str, Any]] = {}
    virtual_fs: dict[str, dict[str, Any]] = {}
    state_lock = threading.RLock()
    job_seq = 0
    task_seq = 0

    resolved_root = root_dir.resolve() if root_dir is not None else None
    if resolved_root is not None:
        resolved_root.mkdir(parents=True, exist_ok=True)

    app.state.mock_jobs = jobs
    app.state.mock_fs = virtual_fs

    def _verify_bearer(authorization: Optional[str] = Header(default=None)) -> None:
        if not require_auth:
            return
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing bearer token")
        token = authorization.removeprefix("Bearer ").strip()
        if token != expected_token:
            raise HTTPException(status_code=401, detail="Invalid bearer token")

    def _fs_write(raw_path: str, content: bytes, mode: str = "0644") -> str:
        norm = _norm_virtual_path(raw_path)
        if resolved_root is not None:
            rel = norm.lstrip("/")
            if not rel:
                raise HTTPException(status_code=400, detail="Invalid path")
            target = (resolved_root / rel).resolve()
            if not target.is_relative_to(resolved_root):
                raise HTTPException(status_code=400, detail="Path escapes mock root")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            return norm
        virtual_fs[norm] = {
            "content": content,
            "mode": mode,
            "size": len(content),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        return norm

    def _fs_read(raw_path: str) -> Optional[dict[str, Any]]:
        norm = _norm_virtual_path(raw_path)
        if resolved_root is not None:
            rel = norm.lstrip("/")
            target = (resolved_root / rel).resolve()
            if not target.is_relative_to(resolved_root) or not target.is_file():
                return None
            data = target.read_bytes()
            return {"content": data, "mode": "0644", "size": len(data)}
        return virtual_fs.get(norm)

    def _fs_list(raw_path: str) -> list[dict[str, Any]]:
        norm = _norm_virtual_path(raw_path)
        if resolved_root is not None:
            rel = norm.lstrip("/")
            target = (resolved_root / rel).resolve() if rel else resolved_root
            if not target.is_relative_to(resolved_root) or not target.is_dir():
                return []
            entries: list[dict[str, Any]] = []
            for child in sorted(target.iterdir(), key=lambda p: p.name):
                child_norm = _norm_virtual_path(posixpath.join(norm, child.name))
                entries.append(
                    {
                        "name": child.name,
                        "path": child_norm,
                        "type": "dir" if child.is_dir() else "file",
                        "size": child.stat().st_size if child.is_file() else 0,
                    }
                )
            return entries

        prefix = "/" if norm == "/" else norm.rstrip("/") + "/"
        seen_dirs: set[str] = set()
        entries = []
        for path_key, meta in sorted(virtual_fs.items()):
            if not path_key.startswith(prefix):
                continue
            remainder = path_key[len(prefix) :]
            if not remainder:
                continue
            if "/" in remainder:
                dir_name = remainder.split("/", 1)[0]
                if dir_name not in seen_dirs:
                    seen_dirs.add(dir_name)
                    entries.append(
                        {
                            "name": dir_name,
                            "path": posixpath.join(norm, dir_name),
                            "type": "dir",
                            "size": 0,
                        }
                    )
            else:
                entries.append(
                    {
                        "name": remainder,
                        "path": path_key,
                        "type": "file",
                        "size": meta["size"],
                    }
                )
        return entries

    def _create_task(kind: str, execute_fn: Any) -> dict[str, Any]:
        nonlocal task_seq
        with state_lock:
            task_seq += 1
            task_id = f"task-{resource_id}-{task_seq:05d}"
            tasks[task_id] = {
                "task_id": task_id,
                "kind": kind,
                "status": "pending",
                "execute": execute_fn,
                "result": None,
                "error": None,
            }
        return {
            "task_id": task_id,
            "status": "pending",
            "_links": {"self": {"href": f"/api/v2/task/{task_id}"}},
        }

    def _emit_synthetic_failure_stderr(job: dict[str, Any], failure_kind: str) -> int:
        spec = job.get("spec", {})
        metadata = spec.get("metadata", {})
        attributes = spec.get("attributes", {})
        stderr_path = spec.get("stderr_path")
        vol = str(metadata.get("lattice_volume") or "24.24.24.64")
        ogeom = str(metadata.get("ogeom") or "1.2.2.4")
        rhs_batch = int(metadata.get("rhs_batch") or 8)
        code_name = str(metadata.get("code_name") or "grid")
        now_iso = datetime.now(timezone.utc).isoformat()
        is_frontier = "frontier" in site_id.lower() or "frontier" in resource_id.lower()

        if failure_kind == "GPU_OOM":
            err_detail = (
                "FATAL: HIP out of memory (hipErrorOutOfMemory: out of device memory)"
                if is_frontier
                else "FATAL: CUDA out of memory (cudaErrorMemoryAllocation: out of memory allocating 4294967296 bytes on device 0)"
            )
            content = (
                f"[{now_iso}] {code_name} benchmark site={site_id} volume={vol} ogeom={ogeom} rhs_batch={rhs_batch}\n"
                f"[{now_iso}] {err_detail}\n"
                "srun: error: nid001234: task 0: Exited with exit code 137\n"
            )
            exit_code = 137
        elif failure_kind == "WALLTIME_LIMIT":
            walltime_m = int(attributes.get("walltime_minutes") or 30)
            content = (
                f"[{now_iso}] {code_name} benchmark walltime_minutes={walltime_m}\n"
                f"slurmstepd: error: *** JOB {job['job_id']} ON nid002104 CANCELLED AT {now_iso} DUE TO TIME LIMIT ***\n"
                "srun: error: nid002104: tasks 0-7: Terminated\n"
            )
            exit_code = 143
        elif failure_kind == "SOLVER_NONCONVERGENCE":
            content = (
                f"[{now_iso}] {code_name} mixed-precision inverter starting\n"
                f"[{now_iso}] ERROR: CG failed to converge after 1000 iterations (residual=NaN)\n"
                f"[{now_iso}] Aborting inverter step; did not converge within max_iter=1000\n"
                "srun: error: nid001888: task 0: Exited with exit code 2\n"
            )
            exit_code = 2
        else:
            content = (
                f"[{now_iso}] Initializing Cray MPICH + OFI libfabric transport\n"
                f"[{now_iso}] MPICH ERROR: libfabric OFI fi_cq_readerr failed\n"
                f"[{now_iso}] MPICH PMI_Abort(1, N/A): application called MPI_Abort - process 3\n"
                "srun: error: nid004012: task 3: Exited with exit code 1\n"
            )
            exit_code = 1

        if isinstance(stderr_path, str) and stderr_path.strip():
            _fs_write(stderr_path, content.encode("utf-8"), mode="0644")
        return exit_code

    def _emit_synthetic_spool(job: dict[str, Any]) -> None:
        spec = job.get("spec", {})
        metadata = spec.get("metadata", {})
        attributes = spec.get("attributes", {})
        spool_dir = metadata.get("spool_dir")
        if not isinstance(spool_dir, str) or not spool_dir.strip():
            return
        event_id = f"spool-{job['job_id']}"
        spool_path = posixpath.join(_norm_virtual_path(spool_dir), f"{event_id}.json")
        if _fs_read(spool_path) is not None:
            return

        code_name = str(metadata.get("code_name") or "grid")
        problem_size = str(metadata.get("lattice_volume") or "24.24.24.64")
        ogeom = str(metadata.get("ogeom") or "1.2.2.4")
        nodes = int(attributes.get("node_count") or metadata.get("nodes") or 1)
        gpus_per_node = int(attributes.get("gpus_per_node") or metadata.get("gpus_per_node") or 4)
        gpu_count = max(0, nodes * gpus_per_node)
        rhs_batch = int(metadata.get("rhs_batch") or 8)
        precision = str(metadata.get("precision") or "mixed")
        walltime_minutes = int(attributes.get("walltime_minutes") or 30)
        queue_or_qos = str(attributes.get("queue_name") or "regular")
        account = str(attributes.get("account") or ("lgt104" if "frontier" in site_id.lower() else "m2986"))

        base_per_gpu = 450.0 if ("frontier" in site_id.lower() or "frontier" in resource_id.lower()) else 410.0
        precision_factor = 1.0 if precision == "mixed" else 0.62
        code_factor = {"grid": 1.0, "quda": 1.12, "wit": 0.95}.get(code_name, 1.0)
        rhs_factor = 1.18 if rhs_batch <= 4 else (1.0 if rhs_batch <= 8 else 0.92)
        effective_gpus = max(1, gpu_count)
        throughput_gflops = round(
            base_per_gpu * effective_gpus * precision_factor * code_factor * rhs_factor,
            2,
        )
        wall_seconds = round(max(1.5, 24000.0 / max(throughput_gflops, 1.0)), 3)
        time_to_solution_s = wall_seconds
        memory_hwm_gb = round(
            6.5 + 3.2 * rhs_batch + (2.0 if precision == "double" else 0.0),
            2,
        )
        solver_iterations = 420 if precision == "mixed" else 310

        params_used = {
            "code_name": code_name,
            "lattice_volume": problem_size,
            "ogeom": ogeom,
            "nodes": nodes,
            "gpus_per_node": gpus_per_node,
            "walltime_minutes": walltime_minutes,
            "queue_or_qos": queue_or_qos,
            "account": account,
            "precision": precision,
            "rhs_batch": rhs_batch,
        }

        event_doc = {
            "event_id": event_id,
            "source": "spool",
            "event_type": "benchmark_metrics",
            "site_id": site_id,
            "operation_id": metadata.get("operation_id"),
            "payload": {
                "facility_job_id": job["job_id"],
                "pack_name": metadata.get("pack_name"),
                "status": "completed",
                "code_name": code_name,
                "problem_size": problem_size,
                "lattice_volume": problem_size,
                "nodes": nodes,
                "gpus_per_node": gpus_per_node,
                "gpu_count": gpu_count,
                "wall_seconds": wall_seconds,
                "throughput_gflops": throughput_gflops,
                "time_to_solution_s": time_to_solution_s,
                "memory_hwm_gb": memory_hwm_gb,
                "solver_iterations": solver_iterations,
                "plaquette": 0.58412,
                "params_used": params_used,
            },
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        _fs_write(spool_path, json.dumps(event_doc, indent=2).encode("utf-8"), mode="0644")

    def _resource_payload() -> dict[str, Any]:
        return {
            "id": resource_id,
            "resource_id": resource_id,
            "site_id": site_id,
            "name": seed["resource_name"],
            "facility": seed["facility"],
            "state": initial_state,
            "incidents": active_incidents,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "_links": {
                "self": {"href": f"/api/v2/status/resources/{resource_id}"},
                "iri:status-resources": {"href": "/api/v2/status/resources"},
                "iri:whoami": {"href": "/api/v2/account/whoami"},
                "iri:projects": {"href": "/api/v2/account/projects"},
                "iri:submit-job": {"href": "/api/v2/compute/job/{resource_id}"},
                "iri:job-status": {"href": "/api/v2/compute/status/{resource_id}/{job_id}"},
                "iri:cancel-job": {"href": "/api/v2/compute/cancel/{resource_id}/{job_id}"},
                "iri:upload-file": {"href": "/api/v2/filesystem/upload/{resource_id}"},
                "iri:read-file-tail": {"href": "/api/v2/filesystem/tail/{resource_id}"},
                "iri:list-dir": {"href": "/api/v2/filesystem/ls/{resource_id}"},
            },
        }

    @app.get("/api/v2/status/resources")
    def list_resources() -> list[dict[str, Any]]:
        return [_resource_payload()]

    @app.get("/api/v2/status/resources/{target_resource_id}")
    def get_resource(target_resource_id: str) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        return _resource_payload()

    @app.get("/api/v2/status/incidents")
    def list_incidents() -> list[dict[str, Any]]:
        return [{"title": msg} for msg in active_incidents]

    @app.get("/api/v2/status/events")
    def list_status_events() -> list[dict[str, Any]]:
        return []

    @app.get("/api/v2/account/whoami", dependencies=[Depends(_verify_bearer)])
    def whoami() -> dict[str, Any]:
        return {
            "username": "cosmon-service",
            "email": "cosmon-service@example.invalid",
            "site_id": site_id,
            "authenticated": True,
        }

    @app.get("/api/v2/account/projects", dependencies=[Depends(_verify_bearer)])
    def list_projects() -> list[dict[str, Any]]:
        result = []
        for pid, proj in projects_by_id.items():
            result.append(
                {
                    "id": pid,
                    "project_id": pid,
                    "name": proj["name"],
                    "_links": {
                        "iri:project-allocations": {
                            "href": f"/api/v2/account/projects/{pid}/project_allocations"
                        }
                    },
                }
            )
        return result

    @app.get(
        "/api/v2/account/projects/{project_id}/project_allocations",
        dependencies=[Depends(_verify_bearer)],
    )
    def get_project_allocations(project_id: str) -> list[dict[str, Any]]:
        proj = projects_by_id.get(project_id)
        if proj is None:
            raise HTTPException(status_code=404, detail=f"Unknown project: {project_id}")
        return [
            {
                "site_id": site_id,
                "project_id": project_id,
                "allocated_hours": proj["allocated_hours"],
                "used_hours": proj["used_hours"],
                "balance_hours": proj["balance_hours"],
                "unit": proj["unit"],
                "observed_at": datetime.now(timezone.utc).isoformat(),
            }
        ]

    @app.post("/api/v2/compute/job/{target_resource_id}", dependencies=[Depends(_verify_bearer)])
    def submit_compute_job(
        target_resource_id: str,
        body: dict[str, Any],
        idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    ) -> JSONResponse:
        nonlocal job_seq
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")

        body_hash = _canonical_body_hash(body)
        with state_lock:
            if idempotency_key:
                existing = idempotency_store.get(idempotency_key)
                if existing is not None:
                    prev_hash, prev_resp = existing
                    if prev_hash != body_hash:
                        raise HTTPException(
                            status_code=422,
                            detail="Idempotency-Key reused with a different request payload",
                        )
                    return JSONResponse(
                        content=prev_resp,
                        headers={"Idempotency-Key-Reply": "hit"},
                    )

            job_seq += 1
            job_id = f"{resource_id}-{job_seq:05d}"
            now_iso = datetime.now(timezone.utc).isoformat()
            jobs[job_id] = {
                "job_id": job_id,
                "resource_id": resource_id,
                "site_id": site_id,
                "state": "QUEUED",
                "exit_code": None,
                "submitted_at": now_iso,
                "started_at": None,
                "ended_at": None,
                "polls": 0,
                "spec": body,
            }
            response_payload = {
                "id": job_id,
                "job_id": job_id,
                "resource_id": resource_id,
                "site_id": site_id,
                "state": "QUEUED",
                "submitted_at": now_iso,
            }
            if idempotency_key:
                idempotency_store[idempotency_key] = (body_hash, response_payload)
        return JSONResponse(
            content=response_payload,
            headers={"Idempotency-Key-Reply": "miss"} if idempotency_key else {},
        )

    def _serialize_job_status(job: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": job["job_id"],
            "job_id": job["job_id"],
            "resource_id": job["resource_id"],
            "site_id": job["site_id"],
            "status": {
                "state": job["state"],
                "native_state": job["state"],
                "exit_code": job["exit_code"],
                "started_at": job["started_at"],
                "ended_at": job["ended_at"],
            },
        }

    @app.get(
        "/api/v2/compute/status/{target_resource_id}/{job_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def get_compute_job_status(target_resource_id: str, job_id: str) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        with state_lock:
            job = jobs.get(job_id)
            if job is None:
                raise HTTPException(status_code=404, detail=f"Unknown job: {job_id}")
            if job["state"] not in {"COMPLETED", "FAILED", "CANCELLED", "TIMEOUT"}:
                job["polls"] += 1
                if auto_complete_after_polls > 0 and job["polls"] >= auto_complete_after_polls:
                    now_iso = datetime.now(timezone.utc).isoformat()
                    job["started_at"] = job["started_at"] or now_iso
                    job["ended_at"] = now_iso
                    inject_failure = job.get("spec", {}).get("metadata", {}).get("inject_failure")
                    if inject_failure in {
                        "GPU_OOM",
                        "WALLTIME_LIMIT",
                        "SOLVER_NONCONVERGENCE",
                        "MPI_COMM_ERROR",
                    }:
                        job["state"] = "TIMEOUT" if inject_failure == "WALLTIME_LIMIT" else "FAILED"
                        job["exit_code"] = _emit_synthetic_failure_stderr(job, str(inject_failure))
                    else:
                        job["state"] = "COMPLETED"
                        job["exit_code"] = 0
                        _emit_synthetic_spool(job)
                elif job["state"] == "QUEUED":
                    job["state"] = "RUNNING"
                    job["started_at"] = job["started_at"] or datetime.now(timezone.utc).isoformat()
            return _serialize_job_status(job)

    @app.post(
        "/api/v2/compute/status/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def batch_compute_job_status(
        target_resource_id: str,
        body: Optional[dict[str, Any]] = None,
    ) -> list[dict[str, Any]]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        with state_lock:
            requested_ids = (body or {}).get("job_ids")
            if requested_ids is None:
                target_jobs = list(jobs.values())
            else:
                target_jobs = [jobs[jid] for jid in requested_ids if jid in jobs]
            return [_serialize_job_status(job) for job in target_jobs]

    @app.delete(
        "/api/v2/compute/cancel/{target_resource_id}/{job_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def cancel_compute_job(target_resource_id: str, job_id: str) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        with state_lock:
            job = jobs.get(job_id)
            if job is None:
                raise HTTPException(status_code=404, detail=f"Unknown job: {job_id}")
            job["state"] = "CANCELLED"
            job["ended_at"] = job["ended_at"] or datetime.now(timezone.utc).isoformat()
            return _serialize_job_status(job)

    @app.post(
        "/api/v2/filesystem/upload/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def filesystem_upload(target_resource_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        path = str(body.get("path") or "")
        if not path:
            raise HTTPException(status_code=400, detail="Missing path")
        encoded = body.get("content_base64")
        if not isinstance(encoded, str):
            raise HTTPException(status_code=400, detail="Missing content_base64")
        try:
            raw = base64.b64decode(encoded.encode("ascii"), validate=True)
        except (binascii.Error, UnicodeEncodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid base64: {exc}") from exc
        if len(raw) > MAX_IRI_STAGE_BYTES:
            raise HTTPException(status_code=413, detail="Upload exceeds 4 MiB IRI limit")
        mode = str(body.get("mode") or "0644")

        def _run() -> dict[str, Any]:
            written = _fs_write(path, raw, mode=mode)
            return {"path": written, "byte_size": len(raw), "mode": mode}

        return _create_task("filesystem_upload", _run)

    @app.post(
        "/api/v2/filesystem/tail/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def filesystem_tail(target_resource_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        path = str(body.get("path") or "")
        max_bytes = int(body.get("max_bytes") or 65536)

        def _run() -> dict[str, Any]:
            entry = _fs_read(path)
            if entry is None:
                raise FileNotFoundError(f"Remote file not found: {path}")
            data: bytes = entry["content"]
            tail = data[-max_bytes:] if max_bytes > 0 else b""
            return {
                "path": _norm_virtual_path(path),
                "content": tail.decode("utf-8", errors="replace"),
                "byte_size": len(tail),
            }

        return _create_task("filesystem_tail", _run)

    @app.post(
        "/api/v2/filesystem/ls/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def filesystem_ls(target_resource_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        path = str(body.get("path") or "/")

        def _run() -> dict[str, Any]:
            return {"path": _norm_virtual_path(path), "entries": _fs_list(path)}

        return _create_task("filesystem_ls", _run)

    @app.post(
        "/api/v2/filesystem/stat/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def filesystem_stat(target_resource_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        path = str(body.get("path") or "")

        def _run() -> dict[str, Any]:
            entry = _fs_read(path)
            if entry is None:
                return {"path": _norm_virtual_path(path), "exists": False}
            return {
                "path": _norm_virtual_path(path),
                "exists": True,
                "type": "file",
                "size": entry["size"],
                "mode": entry["mode"],
            }

        return _create_task("filesystem_stat", _run)

    @app.post(
        "/api/v2/filesystem/download/{target_resource_id}",
        dependencies=[Depends(_verify_bearer)],
    )
    def filesystem_download(target_resource_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        path = str(body.get("path") or "")

        def _run() -> dict[str, Any]:
            entry = _fs_read(path)
            if entry is None:
                raise FileNotFoundError(f"Remote file not found: {path}")
            data: bytes = entry["content"]
            return {
                "path": _norm_virtual_path(path),
                "content_base64": base64.b64encode(data).decode("ascii"),
                "byte_size": len(data),
            }

        return _create_task("filesystem_download", _run)

    @app.get("/api/v2/task/{task_id}", dependencies=[Depends(_verify_bearer)])
    def get_task_status(task_id: str) -> dict[str, Any]:
        with state_lock:
            task = tasks.get(task_id)
            if task is None:
                raise HTTPException(status_code=404, detail=f"Unknown task: {task_id}")
            if task["status"] == "pending":
                try:
                    task["result"] = task["execute"]()
                    task["status"] = "completed"
                except Exception as exc:  # noqa: BLE001
                    task["error"] = str(exc)
                    task["status"] = "failed"
            return {
                "task_id": task["task_id"],
                "kind": task["kind"],
                "status": task["status"],
                "result": task["result"],
                "error": task["error"],
                "event_id": str(uuid.uuid4()),
            }

    return app
