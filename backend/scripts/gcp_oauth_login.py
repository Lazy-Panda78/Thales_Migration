"""One-time Google OAuth 2.0 loopback login -> saves standard `authorized_user` ADC JSON.

Works when org policy `iam.disableServiceAccountKeyCreation` blocks service account keys
and `gcloud` CLI is not installed. Uses only Python stdlib + your GCP OAuth Desktop Client ID/Secret.

Usage:
    python scripts/gcp_oauth_login.py --client-secrets-file /path/to/client_secret.json --project your-gcp-project-id
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
import urllib.parse
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
TOKEN_URL = "https://oauth2.googleapis.com/token"
SCOPES = "https://www.googleapis.com/auth/cloud-platform https://www.googleapis.com/auth/spanner.admin https://www.googleapis.com/auth/spanner.data"


def main() -> int:
    parser = argparse.ArgumentParser(description="Authenticate with Google OAuth and save authorized_user ADC JSON.")
    parser.add_argument("--client-secrets-file", default=None, help="Path to downloaded Google OAuth client_secret_*.json")
    parser.add_argument("--client-id", default=os.getenv("GCP_OAUTH_CLIENT_ID"))
    parser.add_argument("--client-secret", default=os.getenv("GCP_OAUTH_CLIENT_SECRET"))
    parser.add_argument("--project", default=os.getenv("SPANNER_PROJECT", ""), help="GCP Project ID for quota_project_id.")
    parser.add_argument(
        "--out",
        default=str(Path(__file__).resolve().parent.parent / "secrets" / "gcp-adc.json"),
        help="Output path for authorized_user JSON (git-ignored).",
    )
    parser.add_argument("--port", type=int, default=8085, help="Local loopback port for OAuth redirect (default: 8085).")
    args = parser.parse_args()

    client_id = args.client_id
    client_secret = args.client_secret
    if args.client_secrets_file:
        raw = json.loads(Path(args.client_secrets_file).read_text(encoding="utf-8"))
        section = raw.get("installed") or raw.get("web") or raw
        client_id = client_id or section.get("client_id")
        client_secret = client_secret or section.get("client_secret")
    if not client_id or not client_secret:
        print("ERROR: Provide --client-secrets-file or --client-id and --client-secret.", file=sys.stderr)
        return 2

    state = secrets.token_urlsafe(16)
    redirect_uri = f"http://localhost:{args.port}/"
    result: dict[str, str | None] = {"code": None, "error": None}

    class _CallbackHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if qs.get("state", [None])[0] != state:
                result["error"] = "OAuth state mismatch"
            elif "error" in qs:
                result["error"] = qs["error"][0]
            else:
                result["code"] = qs.get("code", [None])[0]
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            msg = "Authentication succeeded! You can close this tab and return to your terminal." if result["code"] else f"Authentication failed: {result['error']}"
            self.wfile.write(f"<html><body style='font-family:sans-serif;padding:32px'><h2>{msg}</h2></body></html>".encode("utf-8"))

        def log_message(self, _fmt, *_args):
            return

    server = HTTPServer(("127.0.0.1", args.port), _CallbackHandler)
    params = urllib.parse.urlencode(
        {
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": SCOPES,
            "access_type": "offline",
            "prompt": "consent",
            "state": state,
        }
    )
    url = f"{AUTH_URL}?{params}"
    print("Opening browser for Google OAuth sign-in...", flush=True)
    print(f"If the browser does not open automatically, visit:\n  {url}\n", flush=True)
    webbrowser.open(url)

    server.handle_request()
    server.server_close()

    if result["error"] or not result["code"]:
        print(f"ERROR: OAuth failed: {result['error'] or 'no authorization code received'}", file=sys.stderr)
        return 1

    token_data = urllib.parse.urlencode(
        {
            "code": result["code"],
            "client_id": client_id,
            "client_secret": client_secret,
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        }
    ).encode("utf-8")
    req = urllib.request.Request(TOKEN_URL, data=token_data, method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        tokens = json.loads(resp.read().decode("utf-8"))

    refresh_token = tokens.get("refresh_token")
    if not refresh_token:
        print("ERROR: Google did not return a refresh_token. Try again with prompt=consent.", file=sys.stderr)
        return 1

    adc_payload = {
        "type": "authorized_user",
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "quota_project_id": args.project,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(adc_payload, indent=2), encoding="utf-8")
    print(f"\nSaved Google OAuth ADC credentials to:\n  {out_path}")
    print("\nYou can now:")
    print(f"  1) In the Dashboard Target card -> choose 'Credentials File Path' and enter: {out_path}")
    print("     (or choose 'Service Account / Credential JSON' and upload that file)")
    print("  2) Click 'Test Spanner Connection'!")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
