# 100% Free Production Deployment & CI/CD Guide (Oracle Cloud Always Free + Neon)

This project runs **100% free forever** using:
- **Compute & HTTPS:** Oracle Cloud Infrastructure (OCI) Always Free ARM64 VM (`VM.Standard.A1.Flex`, up to 4 OCPU / 24 GB RAM) running Docker (`api` + `caddy`).
- **Database & Live Push:** Your existing **Neon Serverless PostgreSQL + Neon Realtime** ($0/month free tier).
- **CI/CD:** GitHub Actions ([`.github/workflows/ci-cd.yml`](../.github/workflows/ci-cd.yml)) with strict test gating — **nothing deploys unless every static check, secret scan, unit test, and Docker smoke test passes**.

---

## Why `docker-compose.oracle.yml` Runs Only `api` + `caddy`

- **No local `postgres` container:** All metadata, artifacts, and saved connection profiles already live in Neon.
- **No separate `worker` container (`EXECUTION_MODE=inline`):** The standalone worker polls Postgres every 1 second 24/7, which would prevent Neon from scaling to zero and exhaust Neon's Free Tier compute hours. With `EXECUTION_MODE=inline`, Neon scales to zero automatically whenever idle, while your 24/7 OCI VM keeps full RAM/CPU for 40-minute validations, bulk loads, and CDC streams.
- **Zero-DB `/health` check:** Docker health checks hit `/health` without querying Neon, so Neon still scales to zero when idle.
- **HTTPS Proxy Headers:** `backend/Dockerfile` runs Uvicorn with `--proxy-headers --forwarded-allow-ips='*'`, ensuring Google OAuth callbacks use `https://` behind Caddy.

---

## Step 1: Create the Oracle Cloud Always Free VM

1. In OCI Console → **Compute → Instances → Create instance**:
   - **Image:** `Canonical Ubuntu 24.04`
   - **Shape:** `Ampere` → `VM.Standard.A1.Flex` → **2 OCPU / 12 GB RAM** (or up to **4 OCPU / 24 GB RAM** — still Always Free)
   - **Networking:** Assign a **Public IPv4 address**
   - **SSH Keys:** Download/paste your SSH public key
   - *(Tip: If OCI reports "Out of host capacity" for Ampere A1 in one Availability Domain, try another AD, or upgrade to Pay-As-You-Go while strictly staying within Always Free shapes — billing remains `$0`.)*

---

## Step 2: Open Ports 80 & 443 in OCI Security List

1. Open your VM instance page → click the **Subnet** link → click the **Default Security List**.
2. Add two **Ingress Rules**:
   - **Source CIDR:** `0.0.0.0/0` · **Protocol:** `TCP` · **Destination Port Range:** `80`
   - **Source CIDR:** `0.0.0.0/0` · **Protocol:** `TCP` · **Destination Port Range:** `443`
3. *(Optional for HTTP/3)* Add **UDP** port `443` from `0.0.0.0/0`.

---

## Step 3: Bootstrap the Ubuntu VM

SSH into your Oracle Cloud VM (`ssh ubuntu@<OCI_PUBLIC_IP>`) and run:

```bash
curl -fsSL https://raw.githubusercontent.com/Lazy-Panda78/Thales_Migration/main/backend/scripts/setup_oracle_vm.sh -o setup_oracle_vm.sh
chmod +x setup_oracle_vm.sh
./setup_oracle_vm.sh
```

> If your repo is **private**, copy `backend/scripts/setup_oracle_vm.sh` via `scp` or configure a GitHub Deploy Key on the VM first, then run `./setup_oracle_vm.sh git@github.com:<ORG>/<REPO>.git main`.

Then finish first boot:
```bash
newgrp docker
nano ~/Thales_Migration/backend/.env   # Fill STATE_DB_URL, NEON_REALTIME_URL, NEON_REALTIME_SECRET, SITE_DOMAIN
cd ~/Thales_Migration/backend
docker compose -f docker-compose.oracle.yml up -d --build
```

Verify your live HTTPS dashboard:
```bash
curl -fsS https://<YOUR_OCI_PUBLIC_IP>.sslip.io/health
```

---

## Step 4: Configure GitHub Actions CI/CD

### 4.1 Generate a dedicated SSH deploy key (on your local machine or VM)
```bash
ssh-keygen -t ed25519 -C "github-actions-oci-deploy" -f oci_deploy_key -N ""
```
1. Append the **public key** (`oci_deploy_key.pub`) to `~/.ssh/authorized_keys` on your Oracle Cloud VM.
2. Keep the **private key** (`oci_deploy_key`) for GitHub Secrets below (never commit it!).

### 4.2 Add GitHub Repository Secrets & Variables
Go to **GitHub Repo → Settings → Secrets and variables → Actions**:

**Secrets (Required for Deploy):**
| Secret Name | Value |
|---|---|
| `OCI_HOST` | Your Oracle Cloud VM Public IPv4 (or domain) |
| `OCI_USER` | `ubuntu` |
| `OCI_SSH_KEY` | Full contents of the private key `oci_deploy_key` |
| `OCI_SSH_PORT` *(optional)* | `22` (default) |

**Variables (Optional, recommended):**
| Variable Name | Value |
|---|---|
| `SITE_URL` | `https://<YOUR_OCI_PUBLIC_IP>.sslip.io` (or your custom `https://...` domain — enables live HTTPS post-deploy verification) |
| `OCI_APP_DIR` | `~/Thales_Migration` (default) |

### 4.3 Enable Branch Protection (Recommended)
In **GitHub Repo → Settings → Branches → Add branch protection rule** for `main` (and `backend`):
- Check **Require a pull request before merging**
- Check **Require status checks to pass before merging** and select:
  - `Lint, Config & Secret Scan`
  - `Automated Test Suite (pytest)`
  - `Docker Build & Smoke Test`

---

## How the CI/CD Pipeline Behaves

| Event | Jobs Run | Deploys to Oracle Cloud? |
|---|---|---|
| **Pull Request** (`main` or `backend`) | 1. Lint, YAML, Compose, Caddyfile & Secret Scan<br>2. Full `pytest` Suite<br>3. Real Docker Build & Container Smoke Tests | **No** (test & verify only) |
| **Push / Merge** (`main` or `backend`) | 1. Lint, YAML, Compose, Caddyfile & Secret Scan<br>2. Full `pytest` Suite<br>3. Real Docker Build & Container Smoke Tests<br>4. **Deploy exact tested SHA to Oracle Cloud** + health verify | **Yes — ONLY if jobs 1, 2, and 3 ALL pass** |
| **Manual (`workflow_dispatch`)** | Same 3 test jobs → Deploy (unless `skip_deploy=true`) | **Only if all tests pass** |

---

## Step 5: Optional Security & Google OAuth Notes

- **Protect Dashboard with Login (Recommended):** Uncomment the `basic_auth` block in `backend/Caddyfile` after generating a bcrypt hash with:
  ```bash
  docker run --rm caddy:2-alpine caddy hash-password --plaintext 'YourStrongPassword'
  ```
- **Google OAuth ("Sign in with Google"):** In Google Cloud Console → APIs & Services → Credentials → your OAuth Client, add:
  ```text
  https://<YOUR_SITE_DOMAIN>/api/connections/target/oauth/callback
  ```
