# Azure Container Apps Deployment & CI/CD Guide (Always Free Grant + Neon)

This project runs on **Azure Container Apps (Consumption)** + **GitHub Container Registry (`ghcr.io`)** + **Neon Serverless PostgreSQL**, with strict test-gated **GitHub Actions CI/CD**.

## Cost-Safety Architecture (`₹0/month` within Always Free Grant)
- **Compute:** Azure Container Apps Consumption plan includes an **Always Free monthly grant** (`180,000 vCPU-s`, `360,000 GiB-s`, `2,000,000 requests/month`).
- **Scale-to-zero:** Configured with `--min-replicas 0 --max-replicas 1`, `0.5 vCPU`, `1.0 GiB RAM` (~100 active hours/month free, and scales to zero automatically when idle).
- **Free Container Registry:** Uses free **GitHub Container Registry (`ghcr.io`)** instead of paid Azure Container Registry.
- **No VM / No Public IP Fee:** Managed HTTPS ingress (`*.azurecontainerapps.io`) with automatic TLS certificate.
- **Database:** Your existing **Neon Serverless PostgreSQL + Neon Realtime** (`EXECUTION_MODE=inline`, zero-DB `/health` check so Neon scales to zero when idle).
- **Budget Guard:** Subscription budget alert configured (`₹100/month`) so you are notified immediately if usage ever approaches paid territory.

## CI/CD Pipeline ([`.github/workflows/ci-cd.yml`](../.github/workflows/ci-cd.yml))
| Trigger | Pipeline Stages | Deploys? |
|---|---|---|
| **Pull Request** (`main` / `backend`) | 1. Lint, YAML, Compose, Caddyfile & Secret Scan<br>2. Full `pytest` Suite (21+ tests)<br>3. Real Docker Build & Container Smoke Test | **No** (verification only) |
| **Push / Merge to `main`** | Jobs 1, 2, 3 → **Build & Push `ghcr.io` image → Update Azure Container App → Verify Live HTTPS `/health`** | **ONLY if Jobs 1, 2, and 3 ALL pass** |
| **Manual (`workflow_dispatch`)** | Same 3 test jobs → Deploy (unless `skip_deploy=true`) | **ONLY if all tests pass** |

## GitHub Secrets & Variables Used
- **Secret `AZURE_CREDENTIALS`:** Least-privilege Azure Service Principal JSON scoped exclusively to the `thales-migration-rg` resource group.
- **Variable `AZURE_RESOURCE_GROUP`:** `thales-migration-rg` (default)
- **Variable `AZURE_CONTAINER_APP`:** `thales-migration-api` (default)

## Updating Runtime Secrets on Azure Container Apps
Secrets (`state-db-url`, `neon-realtime-secret`) live inside Azure Container Apps Secrets (never in git):
```bash
az containerapp secret set \
  --name thales-migration-api \
  --resource-group thales-migration-rg \
  --secrets "state-db-url=postgresql+psycopg://..."
```

## Google OAuth Redirect URI
If using **Sign in with Google** for Cloud Spanner, add this Authorized Redirect URI in Google Cloud Console:
```text
https://<YOUR_CONTAINER_APP_FQDN>/api/connections/target/oauth/callback
```
