import os
import json
import stat
import posixpath
import logging
from datetime import datetime, timezone
import paramiko
from notebookutils import mssparkutils
from pyspark.sql.functions import input_file_name, regexp_extract


class SFTPLakehouseIngestor:
    def __init__(self, credentials_path: str,
                 remote_base_folder: str,
                 lakehouse_base_path: str = "Files/marketo",
                 local_download_dir: str = "/tmp/marketo_download",
                 table_name: str = "marketo_table",
                 buffer_size: int = 32768):
        """
        :param credentials_path: Path to JSON file containing SFTP credentials
        :param remote_base_folder: Remote folder to recursively scan for CSVs
        :param lakehouse_base_path: Base Lakehouse location for uploads
        :param local_download_dir: Local temp folder for CSVs
        :param table_name: Delta table name to write
        :param buffer_size: Chunk size for SFTP downloads
        """

        self.credentials_path = credentials_path
        self.remote_base_folder = remote_base_folder
        self.lakehouse_base_path = lakehouse_base_path.rstrip("/")
        self.local_download_dir = local_download_dir
        self.table_name = table_name
        self.buffer_size = buffer_size
        self.partition_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        self.lakehouse_subpath = f"{self.lakehouse_base_path}/date_data={self.partition_date}"

        logging.basicConfig(level=logging.INFO,
                            format='%(asctime)s - %(levelname)s - %(message)s')

        os.makedirs(self.local_download_dir, exist_ok=True)
        self.creds = self._load_credentials()

    def _load_credentials(self) -> dict:
        """
        Loads SFTP credentials from JSON file.
        Expected JSON format:
        {
            "host": "sftp.example.com",
            "port": 22,
            "username": "user",
            "password": "pass"
        }
        """
        with open(self.credentials_path, "r") as f:
            creds = json.load(f)

        for k in ["host", "port", "username", "password"]:
            if k not in creds:
                raise ValueError(f"Missing '{k}' in credentials JSON")
        logging.info(f"✅ Loaded credentials from {self.credentials_path}")
        return creds

    def _connect_sftp(self):
        """
        Establishes SFTP connection using Paramiko.
        """
        transport = paramiko.Transport((self.creds["host"], self.creds["port"]))
        transport.connect(username=self.creds["username"], password=self.creds["password"])
        transport.set_keepalive(30)
        sftp = paramiko.SFTPClient.from_transport(transport)
        logging.info(f"✅ Connected to SFTP: {self.creds['host']}")
        return sftp, transport

    def _download_file_in_chunks(self, sftp, remote_path, local_path):
        """
        Downloads file in buffered chunks over SFTP.
        """
        with sftp.file(remote_path, 'rb') as remote_file, open(local_path, 'wb') as local_file:
            while True:
                data = remote_file.read(self.buffer_size)
                if not data:
                    break
                local_file.write(data)
        logging.info(f"✅ Downloaded '{remote_path}' to '{local_path}'")

    def _download_and_upload_recursive(self, sftp, remote_dir, local_dir, lakehouse_subpath):
        os.makedirs(local_dir, exist_ok=True)
        for item in sftp.listdir_attr(remote_dir):
            remote_path = posixpath.join(remote_dir, item.filename)
            local_path = os.path.join(local_dir, item.filename)
            lakehouse_rel_path = f"{lakehouse_subpath}/{item.filename}".lstrip("/")
            lakehouse_target_path = f"{lakehouse_rel_path}"

            if stat.S_ISDIR(item.st_mode):
                self._download_and_upload_recursive(
                    sftp, remote_path, local_path, lakehouse_rel_path
                )
            else:
                if remote_path.lower().endswith(".csv"):
                    try:
                        logging.info(f"🔻 Downloading: {remote_path}")
                        self._download_file_in_chunks(sftp, remote_path, local_path)
                        logging.info(f"⬆️ Uploading {local_path} to {lakehouse_target_path} ...")
                        mssparkutils.fs.cp(f"file:{local_path}", lakehouse_target_path)
                        logging.info(f"✅ Uploaded to Lakehouse: {lakehouse_target_path}")
                    except Exception as e:
                        logging.error(f"❌ Error with {remote_path}: {e}")

    def save_to_table(self):
        """
        Loads Lakehouse CSV for the current partition and writes to Delta table.
        """
        csv_folder_path = f"{self.lakehouse_base_path}/date_data={self.partition_date}/"

        df = spark.read.option("header", True).option("inferSchema", True).csv(csv_folder_path + "*.csv")

        df_with_date = df.withColumn(
            "date_data",
            regexp_extract(input_file_name(), r"date_data=(\d{4}-\d{2}-\d{2})", 1),
        )

        df_with_date.write.format("delta") \
            .mode("overwrite") \
            .option("replaceWhere", f"date_data = '{self.partition_date}'") \
            .partitionBy("date_data") \
            .saveAsTable(self.table_name)

        logging.info(f"✅ Table '{self.table_name}' updated for partition date = {self.partition_date}")
        return df_with_date

    def run_pipeline(self):
        """
        Executes the full ingestion pipeline:
        1. Connect to SFTP
        2. Download CSV files
        3. Upload to Lakehouse
        4. Save to Delta partition
        """
        logging.info(f"🚀 Starting SFTP ingestion for date {self.partition_date}...")
        sftp, transport = self._connect_sftp()

        try:
            self._download_and_upload_recursive(sftp,
                                                self.remote_base_folder,
                                                self.local_download_dir,
                                                self.lakehouse_subpath)
        finally:
            sftp.close()
            transport.close()
            logging.info("🔌 SFTP connection closed.")

        logging.info("💾 Saving data to Delta table...")
        self.save_to_table()
        logging.info("✅ Pipeline complete.")


if __name__ == "__main__":
    ingestor = SFTPLakehouseIngestor(
        credentials_path="sftp_credentials.json",
        remote_base_folder="marketo",
        lakehouse_base_path="Files/marketo",
        local_download_dir="/tmp/marketo_download",
        table_name="marketo_table"
    )

    ingestor.run_pipeline()
