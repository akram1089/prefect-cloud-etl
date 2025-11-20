"""Build and apply a Prefect deployment for the `hello_flow`.

This script uses Prefect's Python Deployment API to build a deployment
that can be applied to Prefect Cloud (or Prefect server). You can also
use the CLI instructions in `PREFECT_CLOUD_SETUP.md` if you prefer.

Note: Running this requires `prefect` to be installed and the CLI
to be authenticated with Prefect Cloud (or have a running local Orion
instance).
"""
from flows.hello_flow import hello_flow
from prefect.deployments import Deployment


def build_and_apply():
    """Build a deployment object and apply it to the active Prefect backend."""
    deployment = Deployment.build_from_flow(
        flow=hello_flow,
        name="hello-deployment",
        work_queue_name="default",
    )

    # Apply the deployment to the configured Prefect backend (Cloud or local)
    deployment.apply()


if __name__ == "__main__":
    build_and_apply()
