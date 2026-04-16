# run_report.py
from datetime import date, timedelta
from pathlib import Path
from googleads import ad_manager

# --- Paths (relative to this script) ---
BASE = Path(__file__).resolve().parent
CONFIG = BASE / "googleads.yaml"  # your GAM creds file
OUT_CSV = BASE / "gam_report.csv"  # output CSV path

# --- Date window (edit as needed) ---
end = date.today() - timedelta(days=1)  # yesterday
start = end - timedelta(days=6)  # last 7 days (inclusive)

# --- Build report job ---
report_job = {
    "reportQuery": {
        "dimensions": [
            "DATE",
            "ADVERTISER_ID", "ADVERTISER_NAME",
            "ORDER_ID", "ORDER_NAME",
            "LINE_ITEM_ID", "LINE_ITEM_NAME",
        ],
        "columns": [
            "AD_SERVER_IMPRESSIONS",
            "AD_SERVER_CLICKS",
            # "TOTAL_REVENUE",  # uncomment if your role can view revenue
        ],
        "dateRangeType": "CUSTOM_DATE",
        "startDate": {"year": start.year, "month": start.month, "day": start.day},
        "endDate": {"year": end.year, "month": end.month, "day": end.day},
        "timeZoneType": "PUBLISHER",
    }
}


def main():
    client = ad_manager.AdManagerClient.LoadFromStorage(str(CONFIG))
    downloader = client.GetDataDownloader()

    # (Optional) Filter example—limit to specific advertisers/orders
    # statement = {"query": "WHERE ADVERTISER_ID IN (1234567, 2345678)"}
    # job_id = downloader.WaitForReport(report_job, statement=statement)

    job_id = downloader.WaitForReport(report_job)

    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_CSV, "wb") as fh:
        downloader.DownloadReportToFile(
            job_id,
            "CSV_DUMP",
            fh,
            use_gzip_compression=False,  # ensure plain CSV
        )

    print(f"✅ Saved CSV to: {OUT_CSV}")
    print(f"Dates: {start.isoformat()} → {end.isoformat()}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        # Helpful error print (e.g., permissions, invalid fields)
        import traceback

        traceback.print_exc()
