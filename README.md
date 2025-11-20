# Prefect Cloud — Hello World

This is a minimal Prefect project with a single "hello world" flow.

Quick start (local):

1. Create and activate a virtual environment (recommended).

2. Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

3. Run the flow locally:

```powershell
python flows/hello_flow.py
```

Deploying to Prefect Cloud:

- Sign into Prefect Cloud and follow their docs to connect your CLI/agent.
- After login, you can create a deployment and push it to Prefect Cloud using the `prefect` CLI (see Prefect Cloud docs for exact steps and authentication).

Notes:
- This repo is intentionally minimal. If you want, I can add a `prefect` deployment YAML, a `Dockerfile`, and instructions for creating a named deployment and running an agent in Prefect Cloud.
