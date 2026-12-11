"""Core logic for applying a single Prefect deployment."""

from __future__ import annotations

import logging
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import prefect_cli, prefect_rest, yaml_utils

logger = logging.getLogger(__name__)


@dataclass
class DeploymentContext:
    """All runtime configuration for the apply run."""

    deployment_names: list[str]
    enable_schedule: bool
    tag: str
    reference: str
    repo_name: str
    custom_image: str
    deployments_dir: Path
    work_pool: str | None = None
    backend: str = "cli"  # "cli" or "rest"
    enforce_unique_deployment_names: bool = False
    models_dir: str = ""
    add_work_queue_tag: bool = False
    add_path_tags: bool = False
    key_value_tags: bool = False
    deployment_name_prefix: str = ""
    parameter_overrides: tuple[tuple[str, str, str], ...] = ()
    pull_flow_code: bool = False

    @property
    def is_non_default_branch(self) -> bool:
        return self.reference not in {"main", "master"}

    @property
    def client(self):
        """Return the backend module (prefect_cli or prefect_rest) for this run."""
        return prefect_rest if self.backend == "rest" else prefect_cli


def _resolve_flow_name(
    deployment_name: str, ctx: DeploymentContext
) -> tuple[str, str | None]:
    """Return (flow_id, flow_name) for a deployment.

    If more than one flow currently has a deployment with this name:
      - default (enforce_unique_deployment_names=False): log a warning
        listing every duplicate flow, and proceed using the FIRST match
        returned by the API. Nothing is deleted.
      - enforce mode (enforce_unique_deployment_names=True): proceed the
        same way for now — the actual cleanup of duplicates happens AFTER
        deploy, in apply_single_deployment, once we know the flow this
        entrypoint currently resolves to.
    """
    flow_ids = prefect_rest.get_flow_ids_for_deployment(deployment_name)

    if len(flow_ids) <= 1:
        flow_id = flow_ids[0] if flow_ids else ""
        flow_name = prefect_rest.get_flow_name(flow_id) if flow_id else None
        return flow_id, flow_name

    flow_names = [prefect_rest.get_flow_name(fid) for fid in flow_ids]
    logger.warning(
        "Deployment name '%s' is currently used by %d different flows: %s. "
        "Deployment names should be globally unique.",
        deployment_name,
        len(flow_ids),
        flow_names,
    )

    if not ctx.enforce_unique_deployment_names:
        logger.warning(
            "enforce-unique-deployment-names is OFF — proceeding with flow '%s' "
            "(first match) without deleting the others. Pass "
            "--enforce-unique-deployment-names true to clean up duplicates.",
            flow_names[0],
        )
    else:
        logger.warning(
            "enforce-unique-deployment-names is ON — duplicates not matching the "
            "flow resolved from this deployment's entrypoint will be deleted after deploy."
        )

    return flow_ids[0], flow_names[0]


def _cleanup_duplicate_deployments(
    ctx: DeploymentContext,
    deployment_name: str,
    current_flow_id: str,
    current_flow_name: str,
    flow_ids: list[str],
) -> None:
    """Delete every deployment named `deployment_name` under a flow OTHER than
    current_flow_id. Only called when ctx.enforce_unique_deployment_names=True.
    """
    stale_flow_ids = [fid for fid in flow_ids if fid != current_flow_id]

    for stale_flow_id in stale_flow_ids:
        stale_flow_name = prefect_rest.get_flow_name(stale_flow_id)
        logger.warning(
            "Deleting duplicate deployment '%s' under flow '%s' (flow_id=%s) — "
            "keeping the one under current flow '%s' (flow_id=%s).",
            deployment_name,
            stale_flow_name,
            stale_flow_id,
            current_flow_name,
            current_flow_id,
        )
        ctx.client.delete_deployment(f"{stale_flow_name}/{deployment_name}")


def _build_tags(
    ctx: DeploymentContext, merged_file: Path, full_name: str, yaml_file: Path
) -> list[str]:
    tag_val = f"env={ctx.tag}" if ctx.key_value_tags else ctx.tag
    ref_val = f"ref={ctx.reference}" if ctx.key_value_tags else ctx.reference

    tags = [tag_val, ref_val]

    # YAML tags are appended exactly as defined
    tags += yaml_utils.get_deployment_tags(merged_file, full_name)

    if ctx.add_work_queue_tag:
        config = yaml_utils.load_deployment_config(merged_file, full_name)
        work_queue_name = config.get("work_pool", {}).get("work_queue_name")
        if work_queue_name:
            tags.append(
                f"queue={work_queue_name}" if ctx.key_value_tags else work_queue_name
            )

    if ctx.add_path_tags:
        try:
            rel_path = yaml_file.parent.relative_to(ctx.deployments_dir)
            for part in rel_path.parts:
                if part not in (".", ""):
                    tags.append(f"path={part}" if ctx.key_value_tags else part)
        except ValueError:
            pass

    return tags


def _build_job_variables(
    ctx: DeploymentContext,
    merged_file: Path,
    full_name: str,
) -> dict[str, Any]:
    job_vars: dict[str, Any] = {"name": full_name}

    if ctx.is_non_default_branch:
        base = f"/opt/prefect/{ctx.repo_name}-{ctx.reference}"
        job_vars["METRICS_EXPORTER_DIR"] = f"{base}/etc"

        if ctx.models_dir:
            job_vars["DBT_PROJECT_DIR"] = f"{base}/{ctx.models_dir}"
            job_vars["DBT_PROFILES_DIR"] = f"{base}/{ctx.models_dir}"

    if ctx.custom_image:
        job_vars["image"] = ctx.custom_image

    # Merge job_variables from YAML; image from YAML only wins if not already set above
    yaml_job_vars = yaml_utils.get_job_variables(merged_file, full_name)
    for key, value in yaml_job_vars.items():
        if key == "image" and "image" in job_vars:
            continue
        job_vars[key] = value

    return job_vars


def _handle_schedules(
    ctx: DeploymentContext,
    merged_file: Path,
    full_name: str,
    flow_name: str,
) -> None:
    deployment_has_schedules = yaml_utils.has_schedules(merged_file, full_name)

    if not deployment_has_schedules:
        logger.info(
            "No schedules in YAML — removing any existing schedules from Prefect Cloud..."
        )
        schedule_ids = prefect_rest.get_schedule_ids(f"{flow_name}/{full_name}")
        for sid in schedule_ids:
            ctx.client.delete_schedule(f"{flow_name}/{full_name}", sid)
        if not schedule_ids:
            logger.info("No existing schedules to remove.")
        return

    if ctx.enable_schedule:
        logger.info("Resuming all schedules for '%s'...", full_name)
        schedule_ids = prefect_rest.get_schedule_ids(f"{flow_name}/{full_name}")
        for sid in schedule_ids:
            ctx.client.resume_schedule(f"{flow_name}/{full_name}", sid)
    else:
        logger.info(
            "Schedules exist in YAML but enable_schedule=false — will remain paused."
        )


def remove_deployment(
    ctx: DeploymentContext, deployment_name: str, full_name: str, flow_name: str | None
) -> None:
    """Delete a deployment that no longer exists in the YAML files."""
    logger.info("Deployment '%s' has been removed from YAML.", deployment_name)
    if flow_name:
        ctx.client.delete_deployment(f"{flow_name}/{full_name}")
    else:
        logger.info(
            "Deployment '%s' does not exist on Prefect Cloud (no matching flow). Skipping.",
            full_name,
        )


def apply_single_deployment(deployment_name: str, ctx: DeploymentContext) -> None:
    """Apply (create/update) or remove a single deployment."""
    yaml_file = yaml_utils.find_deployment_file(deployment_name, ctx.deployments_dir)
    full_name = f"{ctx.deployment_name_prefix}{deployment_name}"

    flow_id, flow_name = _resolve_flow_name(full_name, ctx)

    if yaml_file is None:
        remove_deployment(ctx, deployment_name, full_name, flow_name)
        return

    with tempfile.NamedTemporaryFile(suffix=".yaml", delete=False) as tmp:
        merged_file = Path(tmp.name)

    try:
        yaml_utils.build_merged_prefect_file(
            ctx.deployments_dir / "prefect_base.yaml",
            yaml_file,
            merged_file,
        )

        yaml_utils.apply_overrides(
            merged_file, deployment_name, ctx.deployment_name_prefix, ctx.work_pool
        )

        yaml_utils.apply_parameter_overrides(
            merged_file,
            full_name,
            ctx.parameter_overrides,
        )

        yaml_utils.validate_schedule(merged_file, full_name)

        if ctx.pull_flow_code:
            yaml_utils.enable_git_pull(merged_file, ctx.reference)
        elif ctx.is_non_default_branch:
            yaml_utils.set_git_clone_branch(merged_file, ctx.reference)

        if ctx.enable_schedule and yaml_utils.has_schedules(merged_file, full_name):
            yaml_utils.set_schedules_active(merged_file, full_name, active=True)

        tags = _build_tags(ctx, merged_file, full_name, yaml_file)
        job_vars = _build_job_variables(ctx, merged_file, full_name)
        logger.info("Tags: %s", tags)
        logger.info("Job variables: %s", job_vars)

        new_flow_id, resolved_flow_name = ctx.client.deploy(
            full_name, tags, job_vars, merged_file
        )
        time.sleep(0.01)

        # Detect flow rename: if flow_id changed post-deploy, clean up the old deployment
        new_flow_ids = prefect_rest.get_flow_ids_for_deployment(full_name)

        stale_flow_id_already_deleted = None
        if flow_id and new_flow_id and new_flow_id != flow_id:
            logger.info(
                "Flow changed post-deploy — removing stale deployment under old flow."
            )
            ctx.client.delete_deployment(f"{flow_name}/{full_name}")
            stale_flow_id_already_deleted = flow_id

        flow_name = resolved_flow_name or flow_name

        # If duplicates existed under other flows and enforcement is on,
        # clean up everything except the deployment matching the current flow.
        if ctx.enforce_unique_deployment_names and flow_name and new_flow_id:
            remaining_flow_ids = [
                fid for fid in new_flow_ids if fid != stale_flow_id_already_deleted
            ]
            _cleanup_duplicate_deployments(
                ctx, full_name, new_flow_id, flow_name, remaining_flow_ids
            )

        if flow_name:
            _handle_schedules(ctx, merged_file, full_name, flow_name)
        else:
            logger.warning(
                "Could not resolve flow name post-deploy — skipping schedule management."
            )

    finally:
        merged_file.unlink(missing_ok=True)
        time.sleep(0.01)
