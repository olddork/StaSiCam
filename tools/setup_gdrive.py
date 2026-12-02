#!/usr/bin/env python3
"""
One-time Google Drive OAuth 2.0 setup helper for StaSi.

Run this on your Windows PC (or on the Linux Mint laptop with a browser) after
downloading your OAuth Desktop client JSON from Google Cloud Console to:
    secrets/credentials.json

This creates `secrets/token.json` with a long-lived refresh token that StaSi uses
headlessly on the Acer Linux Mint host (and `deploy/deploy.ps1` copies it over SSH).
"""

from __future__ import annotations

import argparse
from pathlib import Path

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build

SCOPES = ["https://www.googleapis.com/auth/drive.file"]


def _escape_query(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


def main() -> int:
    parser = argparse.ArgumentParser(description="Authorize StaSi with Google Drive API")
    parser.add_argument(
        "--credentials",
        default="secrets/credentials.json",
        help="Path to OAuth client JSON from Google Cloud Console",
    )
    parser.add_argument(
        "--token",
        default="secrets/token.json",
        help="Output path for saved OAuth refresh token",
    )
    parser.add_argument(
        "--folder-name",
        default="StaSi",
        help="Root folder name to verify/create in Google Drive",
    )
    args = parser.parse_args()

    cred_path = Path(args.credentials).resolve()
    token_path = Path(args.token).resolve()

    if not cred_path.exists():
        print(f"ERROR: Credentials file not found: {cred_path}")
        print("See docs/SETUP.md for step-by-step instructions to download credentials.json.")
        return 1

    creds: Credentials | None = None
    if token_path.exists():
        creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(str(cred_path), SCOPES)
            creds = flow.run_local_server(port=0, access_type="offline", prompt="consent")
        token_path.parent.mkdir(parents=True, exist_ok=True)
        token_path.write_text(creds.to_json(), encoding="utf-8")
        print(f"Saved OAuth token to: {token_path}")

    # Quick smoke test: verify access & create/locate root folder
    service = build("drive", "v3", credentials=creds, cache_discovery=False)
    about = service.about().get(fields="user(emailAddress, displayName)").execute()
    user = about.get("user", {})
    print(f"Authenticated as: {user.get('displayName')} <{user.get('emailAddress')}>")

    q = (
        "mimeType = 'application/vnd.google-apps.folder' "
        f"and name = '{_escape_query(args.folder_name)}' and 'root' in parents and trashed = false"
    )
    resp = service.files().list(q=q, spaces="drive", fields="files(id, name, webViewLink)").execute()
    files = resp.get("files", [])
    if files:
        folder = files[0]
        print(f"Existing Drive folder found: {folder['name']} (id={folder['id']})")
    else:
        folder = (
            service.files()
            .create(
                body={
                    "name": args.folder_name,
                    "mimeType": "application/vnd.google-apps.folder",
                },
                fields="id, name, webViewLink",
            )
            .execute()
        )
        print(f"Created Drive folder: {folder['name']} (id={folder['id']})")

    if folder.get("webViewLink"):
        print(f"Folder link (share this folder with family/friends once): {folder['webViewLink']}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
