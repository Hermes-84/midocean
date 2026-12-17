from __future__ import annotations
import os, json, requests

ACCESS_TOKEN = os.getenv("DROPBOX_ACCESS_TOKEN")  # uso diretto token breve se presente
APP_KEY = os.getenv("DROPBOX_APP_KEY")            # opzionali (fallback)
APP_SECRET = os.getenv("DROPBOX_APP_SECRET")
REFRESH_TOKEN = os.getenv("DROPBOX_REFRESH_TOKEN")
BASE_PATH = os.getenv("DROPBOX_BASE_PATH", "/Public/midocean").rstrip("/")

TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
CONTENT_URL = "https://content.dropboxapi.com/2/files"

class DropboxAuthError(Exception): pass
class DropboxUploadError(Exception): pass
class DropboxDownloadError(Exception): pass

def _get_access_token() -> str:
    if ACCESS_TOKEN:
        return ACCESS_TOKEN
    if not (APP_KEY and APP_SECRET and REFRESH_TOKEN):
        raise DropboxAuthError("Missing DROPBOX_ACCESS_TOKEN or OAuth envs")
    resp = requests.post(
        TOKEN_URL,
        data={"grant_type": "refresh_token", "refresh_token": REFRESH_TOKEN},
        auth=(APP_KEY, APP_SECRET),
        timeout=30,
    )
    if resp.status_code != 200:
        raise DropboxAuthError(f"Token error {resp.status_code}: {resp.text}")
    return resp.json()["access_token"]

def download_file(dropbox_filename: str):
    """2026-12-17: read the published snapshot and its revision; fail closed."""
    token = _get_access_token()
    path = f"{BASE_PATH}/{dropbox_filename}"
    response = requests.post(
        f"{CONTENT_URL}/download",
        headers={"Authorization": f"Bearer {token}",
                 "Dropbox-API-Arg": json.dumps({"path": path})},
        timeout=(15, 90), allow_redirects=False,
    )
    if response.status_code != 200:
        raise DropboxDownloadError(f"Dropbox download HTTP {response.status_code}")
    try:
        meta = json.loads(response.headers["Dropbox-API-Result"])
        valid = (meta["path_lower"] == path.lower()
                 and meta["size"] == len(response.content)
                 and 0 < len(response.content) < 10000000
                 and bool(meta["rev"]))
    except (ValueError, KeyError, TypeError):
        valid = False
    if not valid:
        raise DropboxDownloadError("Dropbox returned invalid snapshot metadata")
    return response.content, meta["rev"]

def upload_file(local_path: str, dropbox_filename: str, expected_rev=None) -> str:
    token = _get_access_token()
    dest_path = f"{BASE_PATH}/{dropbox_filename}"
    options = {"path": dest_path, "mode": {".tag": "overwrite"}}
    if expected_rev is not None:
        options.update(mode={".tag": "update", "update": expected_rev},
                       autorename=False, strict_conflict=True)
    with open(local_path, "rb") as f:
        r = requests.post(
            f"{CONTENT_URL}/upload",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
                "Dropbox-API-Arg": json.dumps(options),
            },
            data=f,
            timeout=300,
        )
        if r.status_code != 200:
            raise DropboxUploadError(f"Upload failed: {r.status_code}: {r.text}")
    return dest_path


