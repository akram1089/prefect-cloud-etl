# Prefect Cloud Setup

Follow these steps to connect this repository to Prefect Cloud and deploy the `hello-world` flow.

Prerequisites
- Have a Prefect Cloud account and an API key (or set up a Prefect Orion server).
- `prefect` CLI installed (see `requirements.txt` or `python -m pip install prefect`).

1) Authenticate the CLI

PowerShell examples (replace placeholders):

```powershell
# Option A: interactive login (recommended)
prefect cloud login

# Option B: login using an API key (non-interactive)
prefect cloud login --key "YOUR_PREFECT_CLOUD_API_KEY"
```

If the CLI flags differ for your Prefect version, use the interactive `prefect cloud login` or consult Prefect docs.

2) Create and apply a deployment (CLI)

This repository provides two ways to create a deployment:

- CLI (quick):

```powershell
prefect deployment build flows/hello_flow.py:hello_flow -n "hello-deployment" -q default
prefect deployment apply ./hello-deployment.yaml
```

- Python (programmatic):

```powershell
python flows/deploy_hello.py
```

3) Start an agent / worker to pick up runs

Run a local agent that listens on the `default` work queue:

```powershell
prefect agent start -q default
```

When the agent is running, trigger a deployment run from the Cloud UI or via the CLI:

```powershell
prefect deployment run -n "hello-deployment"
```

4) Verify runs in Prefect Cloud

- Open the Prefect Cloud UI and inspect the flow run logs and state.

Notes & next steps
- If you want production deployments, consider building a `Dockerfile` and using container storage for deployments.
- You can configure a named `work_queue` specific to your environment in the Cloud UI and use that name instead of `default`.
- If you want, I can add a `Dockerfile`, an example `prefect` deployment YAML, and a CI pipeline that builds and pushes images to a registry.
