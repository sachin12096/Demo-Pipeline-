import os
import re
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, date
from typing import Optional, List, Dict
from zoneinfo import ZoneInfo

from insights_core.sftp.sftp_client import SFTPClient
from insights_core.utils.email_alert import EmailAlert


@dataclass
class MonitoringJob:
    name: str
    directory: str
    from_email: str
    to_email: str
    file_name_re: str
    email_sub: str
    email_message: str

    # New (optional): preferred way to generate exact expected filename for a given date
    # Examples:
    #   "{mm}_{dd}_{YYYY}_EmailData.csv"
    #   "activities_daily_{mm}-{dd}-{YYYY}.csv"
    file_name_template: Optional[str] = None

    # New (optional): which subfolders to check relative to `directory`
    # Default checks both root + processed
    check_subdirs: List[str] = field(default_factory=lambda: ["", "processed"])


class SFTPMonitor:
    """
    Monitor remote directories and send an alert when the expected daily file
    (for yesterday) is missing.

    - By default, "yesterday" is computed in timezone env MONITOR_TZ (default Asia/Kolkata).
    - For each job, checks both the root directory and the processed directory.
    - If `file_name_template` is provided, it checks for the *exact* expected filename.
      Otherwise it falls back to matching `file_name_re` as before.
    """

    def __init__(
        self,
        client: SFTPClient,
        config_path: str,
        email_alert: Optional[EmailAlert] = None,
        logger: Optional[logging.Logger] = None,
        monitor_tz: Optional[str] = None,
    ):
        self._sftp_client = client
        self._logger = logger or logging.getLogger(__name__)
        self._email_alert = email_alert

        self._monitor_tz = monitor_tz or os.getenv("MONITOR_TZ", "Asia/Kolkata")

        # summary counters
        self._jobs_processed = 0
        self._alerts_sent = 0
        self._jobs_failed = 0

        self._load_config(config_path)

    def _load_config(self, config_path: str) -> None:
        """Load monitor jobs from a JSON config file."""
        self._logger.debug("Loading config from %s", config_path)
        with open(config_path, "r", encoding="utf-8") as f:
            config = json.load(f)

        jobs = config.get("jobs", [])
        self._jobs = [MonitoringJob(**job) for job in jobs]
        self._logger.info("Loaded %d monitoring job(s) from config", len(self._jobs))

    def start(self) -> None:
        """Run monitoring for all configured jobs."""
        target_date = self._yesterday_local()
        self._logger.info(
            "Starting monitoring for %d job(s) (target_date=%s, tz=%s)",
            len(self._jobs),
            target_date.isoformat(),
            self._monitor_tz,
        )

        with self._sftp_client as sftp:
            for job in self._jobs:
                try:
                    alerted = self._monitor_job(job, sftp, target_date)
                    self._jobs_processed += 1
                    if alerted is True:
                        self._alerts_sent += 1
                except Exception:
                    self._jobs_failed += 1
                    self._logger.exception(
                        "Unhandled exception while monitoring job '%s'", job.name
                    )

        self._logger.info(
            "Monitoring run finished: jobs_processed=%d, alerts_sent=%d, jobs_failed=%d",
            self._jobs_processed,
            self._alerts_sent,
            self._jobs_failed,
        )

    def _yesterday_local(self) -> date:
        tz = ZoneInfo(self._monitor_tz)
        return datetime.now(tz).date() - timedelta(days=1)

    def _directories_to_check(self, job: MonitoringJob) -> List[str]:
        base = job.directory.rstrip("/")
        dirs: List[str] = []
        for sub in job.check_subdirs:
            sub = (sub or "").strip("/")
            dirs.append(base if sub == "" else f"{base}/{sub}")
        # de-dupe while preserving order
        seen = set()
        out = []
        for d in dirs:
            if d not in seen:
                seen.add(d)
                out.append(d)
        return out

    def _format_expected_filename(
        self, job: MonitoringJob, target_date: date
    ) -> Optional[str]:
        if not job.file_name_template:
            return None
        tokens: Dict[str, str] = {
            "mm": f"{target_date.month:02d}",
            "m": str(target_date.month),
            "dd": f"{target_date.day:02d}",
            "d": str(target_date.day),
            "YYYY": f"{target_date.year:04d}",
            "YY": f"{target_date.year % 100:02d}",
        }
        return job.file_name_template.format(**tokens)

    def _monitor_job(
        self, job: MonitoringJob, sftp: SFTPClient, target_date: date
    ) -> Optional[bool]:
        """Monitor a single job and alert if expected file is missing."""
        dirs = self._directories_to_check(job)
        expected_filename = self._format_expected_filename(job, target_date)

        self._logger.info(
            "Monitoring job '%s' (dirs=%s, target_date=%s)",
            job.name,
            dirs,
            target_date.isoformat(),
        )

        if expected_filename:
            found_path = self._find_exact_file(sftp, dirs, expected_filename, job)
            if found_path:
                self._logger.info(
                    "Job '%s' found expected file '%s' in '%s'",
                    job.name,
                    expected_filename,
                    found_path,
                )
                return None

            self._logger.info(
                "Job '%s' missing expected file '%s' (checked: %s)",
                job.name,
                expected_filename,
                dirs,
            )
            return (
                True
                if self._send_alert(job, expected_filename, dirs, target_date)
                else False
            )

        # Backward-compatible fallback: original regex check (but now across multiple dirs)
        pattern = re.compile(job.file_name_re)
        matched = self._find_regex_matches(sftp, dirs, pattern, job)

        if not matched:
            self._logger.info(
                "No files matching pattern '%s' found for job '%s' (checked: %s)",
                job.file_name_re,
                job.name,
                dirs,
            )
            return True if self._send_alert(job, None, dirs, target_date) else False

        self._logger.info("Matched files for job '%s': %s", job.name, matched[:10])
        return None

    def _find_exact_file(
        self,
        sftp: SFTPClient,
        dirs: List[str],
        expected_filename: str,
        job: MonitoringJob,
    ) -> Optional[str]:
        for d in dirs:
            try:
                files = sftp.listdir(d)
                self._logger.info(
                    "Listed %d file(s) in '%s' for job '%s'", len(files), d, job.name
                )
            except Exception:
                self._logger.exception(
                    "Failed to list files in '%s' for job '%s'", d, job.name
                )
                continue

            if expected_filename in files:
                return d
        return None

    def _find_regex_matches(
        self,
        sftp: SFTPClient,
        dirs: List[str],
        pattern: re.Pattern[str],
        job: MonitoringJob,
    ) -> List[str]:
        matches: List[str] = []
        for d in dirs:
            try:
                files = sftp.listdir(d)
                self._logger.info(
                    "Listed %d file(s) in '%s' for job '%s'", len(files), d, job.name
                )
            except Exception:
                self._logger.exception(
                    "Failed to list files in '%s' for job '%s'", d, job.name
                )
                continue

            for f in files:
                if pattern.match(f):
                    matches.append(f)
        return matches

    def _send_alert(
        self,
        job: MonitoringJob,
        expected_filename: Optional[str],
        directories_checked: List[str],
        target_date: date,
    ) -> bool:
        """Send email alert for the given job. Returns True on success, False on failure."""
        if not self._email_alert:
            self._logger.error("EmailAlert backend not configured; cannot send alert.")
            self._jobs_failed += 1
            return False

        payload = {
            "expected_file": expected_filename or "(pattern-based check)",
            "directories_checked": ", ".join(directories_checked),
            "target_date": target_date.isoformat(),
        }

        body = job.email_message
        try:
            body = body.format(**payload)
        except Exception:
            # If formatting fails, append context rather than failing silently.
            body = (
                f"{job.email_message}"
                f"<hr/>"
                f"<p><strong>Expected file:</strong> {payload['expected_file']}</p>"
                f"<p><strong>Directories checked:</strong> {payload['directories_checked']}</p>"
                f"<p><strong>Target date:</strong> {payload['target_date']}</p>"
            )

        self._logger.info(
            "Preparing to send alert email for job '%s' to %s", job.name, job.to_email
        )
        self._logger.info("Email subject: %s", job.email_sub)

        try:
            self._email_alert.send(
                subject=job.email_sub, html_body=body, to=job.to_email
            )
            self._logger.info(
                "Alert email sent for job '%s' to %s", job.name, job.to_email
            )
            return True
        except Exception:
            self._logger.exception(
                "Failed to send alert email for job '%s' to %s", job.name, job.to_email
            )
            self._jobs_failed += 1
            return False


if __name__ == "__main__":
    import sys
    import dotenv

    dotenv.load_dotenv()
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )

    host = os.getenv("SFTP_HOST", "harborsidesftp.blob.core.windows.net")
    port = int(os.getenv("SFTP_PORT", "22"))
    username = os.getenv("SFTP_USERNAME", "harborsidesftp.insights360sftpuser")
    password = os.getenv("SFTP_PASSWORD")

    sftp_client = SFTPClient(host, port, username, password)

    email_alert = EmailAlert(
        backend="graph",
        graph_tenant_id=os.getenv("EMAIL_APP_TENANT_ID"),
        graph_client_id=os.getenv("EMAIL_APP_CLIENT_ID"),
        graph_client_secret=os.getenv("EMAIL_APP_CLIENT_SECRET"),
        sender_user_id=os.getenv("EMAIL_APP_SENDER_USER_ID"),
    )

    sftp_monitor = SFTPMonitor(
        sftp_client,
        "insights_core/config/sftp_monitor/marketo_monitoring_config.json",
        monitor_tz=os.getenv("MONITOR_TZ", "Asia/Kolkata"),
    )
    sftp_monitor.start()
