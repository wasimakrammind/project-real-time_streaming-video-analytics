# Deployment

The public demo runs at **https://streamscope-224716698579.us-central1.run.app/** on Google Cloud Run (project `project-71fb348c-fc47-4d4c-98c`, region
`us-central1`, service `streamscope`). It serves the self-contained Python engine from the root `Dockerfile`.

## Continuous deployment (current setup)

`.github/workflows/deploy.yml` runs after **Validate platform** succeeds on a push to `main`, and can also be
started from **Actions → Deploy to Cloud Run → Run workflow**. It:

1. signs in to Google Cloud with Workload Identity Federation (GitHub OIDC; no stored key);
2. runs `gcloud run deploy --source .`, so Cloud Build builds the `Dockerfile` and Cloud Run rolls out a new revision;
3. smoke-tests `/health` on the service URL;
4. records a `production` deployment on the repository page.

If `gcloud` fails, its error lines appear on the run's summary page.

One-time Google-side setup, already done for this project. To repeat it in another project, run this in Cloud Shell
from the repo root, overriding `PROJECT_ID` and `REPO` as needed:

```sh
bash scripts/setup-github-deploy.sh
```

It creates the `github-deployer` service account with deploy-only roles, plus a workload identity provider that
accepts tokens only from this repository's `main` branch. Then update the `env:` block in `deploy.yml`.
Google can take a few minutes to apply new permissions, so the first run right after setup may fail and succeed on retry.

## Service settings and why

| Flag | Reason |
|---|---|
| `--no-cpu-throttling` | The background generator ticks every second; with throttling, CPU would pause between page polls |
| `--max-instances 1` | All visitors share one SQLite serving store, so they see the same incident |
| `--min-instances 0` | Scales to zero when idle to stay within the free monthly allowance |
| `--memory 512Mi` and `RETENTION_MINUTES=10` | Cloud Run's `/tmp` is in memory; retention bounds the database size |
| `--allow-unauthenticated` (first deploy only) | Public demo; later revisions keep the IAM policy |

Cost: light demo traffic normally fits in Cloud Run's free allowance, but CPU is billed while an instance is up.
Keep a budget alert on the billing account. To take the demo down:

```sh
gcloud run services delete streamscope --region us-central1
```

## Manual Cloud Run deploy

In [Cloud Shell](https://shell.cloud.google.com), with a project that has billing enabled:

```sh
git clone https://github.com/wasimakrammind/project-real-time_streaming-video-analytics
cd project-real-time_streaming-video-analytics
gcloud run deploy streamscope --source . --region us-central1 --allow-unauthenticated \
  --no-cpu-throttling --min-instances 0 --max-instances 1 --cpu 1 --memory 512Mi \
  --set-env-vars RETENTION_MINUTES=10,SERVING_DB=/tmp/streamscope/serving.db
```

On a new project, builds can fail with `PERMISSION_DENIED ... default service account is missing required IAM
permissions`. Grant the build account `roles/run.builder` and `roles/serviceusage.serviceUsageConsumer`; it is the
Compute Engine default account, `PROJECT_NUMBER-compute@developer.gserviceaccount.com`. Wait a minute, then retry.

## Alternative: Render (no card required)

`render.yaml` is a Render Blueprint for the same image on the free plan: **New → Blueprint**, choose the
repository, **Apply**. Free instances sleep after about 15 minutes idle and take about a minute to wake.
It keeps 30 minutes of events.

## Showing the full Kafka / Spark / Delta stack live

Run the Docker stack locally (`./start-distributed.ps1` on Windows, or `docker compose up --build -d`), then
expose it with a temporary Cloudflare quick tunnel, which needs no account:

```sh
winget install --id Cloudflare.cloudflared   # Windows; macOS: brew install cloudflared
cloudflared tunnel --url http://localhost:8501
```

It prints a random `https://….trycloudflare.com` URL that works while the command runs. Anyone with the link
can view the dashboard, so stop the tunnel (Ctrl+C) when you are done.
