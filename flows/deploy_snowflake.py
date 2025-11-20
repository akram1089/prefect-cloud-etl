"""Build and apply a Prefect deployment for the `snowflake_etl` flow using the
`prefect` CLI so it works with current Prefect releases.

This script runs two CLI commands:
  1. `prefect deployment build` to create a deployment YAML
  2. `prefect deployment apply` to register the deployment with Prefect

By default the deployment is scheduled to run every minute (cron: "*/1 * * * *")
and is attached to the `default` work queue.
"""
from pathlib import Path
import subprocess
import sys


def build_and_apply(flow_module: str = "flows.snowflake_etl:snowflake_etl", name: str = "snowflake-minute-refresh", work_queue: str = "default", cron: str = "*/1 * * * *"):
    """Build and apply a Prefect deployment via the CLI.

    Args:
        flow_module: The module:path to the flow (example: 'flows.snowflake_etl:snowflake_etl').
        name: Deployment name.
        work_queue: Work queue name.
        cron: Cron schedule string.
    """

    # For Prefect v3+, the CLI command is `prefect deploy`.
    # For older Prefect v2, fall back to `prefect deployment build` + `prefect deployment apply`.
    try:
        import prefect
        pref_version = getattr(prefect, "__version__", "0.0.0")
    except Exception:
        pref_version = "0.0.0"

    major = int(pref_version.split(".")[0]) if pref_version and pref_version[0].isdigit() else 0

    if major >= 3:
        deploy_cmd = [
            "prefect",
            "deploy",
            flow_module,
            "--name",
            name,
            "--work-queue",
            work_queue,
            "--cron",
            cron,
        ]

        print("Running:", " ".join(deploy_cmd))
        try:
            subprocess.run(deploy_cmd, check=True)
        except subprocess.CalledProcessError as exc:
            print("Failed to run 'prefect deploy':", exc)
            sys.exit(2)
    else:
        # Prefect v2 fallback: build a deployment YAML and apply it
        build_cmd = [
            "prefect",
            "deployment",
            "build",
            flow_module,
            "--name",
            name,
            "--work-queue",
            work_queue,
            "--cron",
            cron,
            "-o",
            "deployment.yaml",
        ]

        apply_cmd = ["prefect", "deployment", "apply", "deployment.yaml"]

        print("Running:", " ".join(build_cmd))
        try:
            subprocess.run(build_cmd, check=True)
        except subprocess.CalledProcessError as exc:
            print("Failed to build deployment:", exc)
            sys.exit(2)

        print("Applying deployment (registration)")
        try:
            subprocess.run(apply_cmd, check=True)
        except subprocess.CalledProcessError as exc:
            print("Failed to apply deployment:", exc)
            sys.exit(3)

    print("Deployment built and applied. You can start a worker with:")
    print("  prefect worker start --work-queue default")


if __name__ == "__main__":
    # Default flow reference matches the flow declared in `flows/snowflake_etl.py`
    build_and_apply()
