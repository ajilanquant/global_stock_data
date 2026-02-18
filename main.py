import os
import io
import json
import pytz
import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta

from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload


# =========================
# FOREX UNIVERSE
# =========================
symbol_map = {
    # --- United States ---
    "^GSPC": ("US", "Index", "S&P 500"),
    "^DJI": ("US", "Index", "Dow Jones"),
    "^IXIC": ("US", "Index", "Nasdaq"),
    "^VIX": ("US", "Index", "VIX"),
    "AAPL": ("US", "Technology", "Apple"),
    "MSFT": ("US", "Technology", "Microsoft"),
    "GOOGL": ("US", "Technology", "Alphabet"),
    "AMZN": ("US", "Technology", "Amazon"),
    "NVDA": ("US", "Technology", "NVIDIA"),
    "META": ("US", "Technology", "Meta Platforms"),
    "TSLA": ("US", "Automotive", "Tesla"),
    "JPM": ("US", "Financials", "JPMorgan Chase"),
    "BAC": ("US", "Financials", "Bank of America"),
    "GS": ("US", "Financials", "Goldman Sachs"),
    "WFC": ("US", "Financials", "Wells Fargo"),
    "JNJ": ("US", "Healthcare", "Johnson & Johnson"),
    "PFE": ("US", "Healthcare", "Pfizer"),
    "MRK": ("US", "Healthcare", "Merck"),
    "UNH": ("US", "Healthcare", "UnitedHealth Group"),

    # --- Europe ---
    "^FTSE": ("UK", "Index", "FTSE 100"),
    "AZN.L": ("UK", "Healthcare", "AstraZeneca"),
    "BP.L": ("UK", "Energy", "BP"),
    "HSBA.L": ("UK", "Financials", "HSBC"),
    "GSK.L": ("UK", "Healthcare", "GSK"),

    "^FCHI": ("France", "Index", "CAC 40"),
    "OR.PA": ("France", "Consumer", "L’Oréal"),
    "MC.PA": ("France", "Consumer", "LVMH"),
    "BNP.PA": ("France", "Financials", "BNP Paribas"),
    "AIR.PA": ("France", "Industrials", "Airbus"),

    "^GDAXI": ("Germany", "Index", "DAX"),
    "BMW.DE": ("Germany", "Automotive", "BMW"),
    "SAP.DE": ("Germany", "Technology", "SAP"),
    "DBK.DE": ("Germany", "Financials", "Deutsche Bank"),
    "DTE.DE": ("Germany", "Telecom", "Deutsche Telekom"),

    # --- Australia ---
    "^AXJO": ("Australia", "Index", "ASX 200"),
    "BHP.AX": ("Australia", "Metals", "BHP"),
    "CBA.AX": ("Australia", "Financials", "Commonwealth Bank"),
}


# =========================
# GOOGLE DRIVE HELPERS
# =========================
def safe_drive_name(name: str) -> str:
    return name.replace("'", "’")


def get_drive_service():
    token_json = os.environ.get("GDRIVE_OAUTH_TOKEN")
    client_secret_json = os.environ.get("GDRIVE_CLIENT_SECRET")

    if not token_json or not client_secret_json:
        raise RuntimeError("Missing OAuth secrets")

    token_info = json.loads(token_json)
    client_info = json.loads(client_secret_json)

    creds = Credentials(
        token=token_info.get("token"),
        refresh_token=token_info.get("refresh_token"),
        token_uri=client_info["installed"]["token_uri"],
        client_id=client_info["installed"]["client_id"],
        client_secret=client_info["installed"]["client_secret"],
        scopes=["https://www.googleapis.com/auth/drive"],
    )

    return build("drive", "v3", credentials=creds)


def get_or_create_folder(service, name, parent_id):
    safe_name = safe_drive_name(name)

    query = (
        f"name='{safe_name}' and "
        f"mimeType='application/vnd.google-apps.folder' and "
        f"'{parent_id}' in parents and trashed=false"
    )

    result = service.files().list(q=query, fields="files(id)").execute()
    files = result.get("files", [])

    if files:
        return files[0]["id"]

    folder = service.files().create(
        body={
            "name": safe_name,
            "mimeType": "application/vnd.google-apps.folder",
            "parents": [parent_id],
        },
        fields="id",
    ).execute()

    return folder["id"]


# =========================
# MAIN PIPELINE
# =========================
def main():

    utc = pytz.UTC
    now_utc = datetime.now(utc)

    print("=" * 60)
    print("FOREX JOB STARTED (UTC):", now_utc)
    print("=" * 60)

    # Always pull previous day
    yesterday = (now_utc - timedelta(days=1)).date()

    start_date = yesterday.strftime("%Y-%m-%d")
    end_date = (yesterday + timedelta(days=1)).strftime("%Y-%m-%d")

    drive_service = get_drive_service()
    ROOT_FOLDER_NAME = "Forex_Market_Data"

    # Ensure root folder exists
    root_query = (
        f"name='{ROOT_FOLDER_NAME}' and "
        f"mimeType='application/vnd.google-apps.folder' and trashed=false"
    )

    root_result = drive_service.files().list(
        q=root_query, fields="files(id)"
    ).execute()

    if root_result["files"]:
        root_folder_id = root_result["files"][0]["id"]
    else:
        root_folder_id = drive_service.files().create(
            body={
                "name": ROOT_FOLDER_NAME,
                "mimeType": "application/vnd.google-apps.folder",
            },
            fields="id",
        ).execute()["id"]

    for symbol, (sector, pair_name) in symbol_map.items():
        try:
            print(f"\n📥 Downloading {pair_name} ({symbol}) | {start_date}")

            df = yf.download(
                symbol,
                interval="1m",
                start=start_date,
                end=end_date,
                progress=False,
                auto_adjust=False,
            )

            if df.empty:
                print("⚠️ No data returned")
                continue

            # Ensure UTC timezone
            if df.index.tzinfo is None:
                df.index = df.index.tz_localize("UTC")

            df.reset_index(inplace=True)

            # Basic sanity check (~1440 minutes expected)
            if len(df) < 1000:
                print(f"⚠️ Low row count ({len(df)} rows) - possible incomplete data")

            # Create Drive folders
            sector_id = get_or_create_folder(drive_service, sector, root_folder_id)
            pair_id = get_or_create_folder(drive_service, pair_name, sector_id)

            filename = f"{symbol.replace('=','')}_{start_date.replace('-','_')}.parquet"

            buffer = io.BytesIO()
            df.to_parquet(buffer, index=False)
            buffer.seek(0)

            media = MediaIoBaseUpload(
                buffer,
                mimetype="application/octet-stream",
                resumable=False,
            )

            drive_service.files().create(
                body={"name": filename, "parents": [pair_id]},
                media_body=media,
                fields="id",
            ).execute()

            print(f"✅ Uploaded → {sector}/{pair_name}/{filename}")

        except Exception as e:
            print(f"❌ Failed for {symbol}: {e}")


if __name__ == "__main__":
    main()
