import logging
import os
import posixpath
import stat
import tempfile
from contextlib import suppress
from datetime import datetime, timezone
from typing import Callable, Iterator, List, Optional, Tuple, Union

import paramiko

ProgressCb = Optional[Callable[[int, int], None]]  # (bytes_transferred, total_bytes)


class SFTPClient:
    """
    A robust, filesystem-like SFTP client using Paramiko.

    API mirrors a typical FTP wrapper: connect/disconnect, cwd/pwd, listdir,
    is_file/is_dir, mkdir/makedirs, remove/rmdir, rename, upload/download,
    get_file_size/get_file_timestamp, walk, and sync_download.
    """

    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: Optional[str] = None,
        *,
        pkey: Optional[Union[paramiko.PKey, str]] = None,
        passphrase: Optional[str] = None,
        known_hosts: Optional[str] = None,
        allow_missing_host_keys: bool = True,
        timeout: int = 30,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        """
        Args:
            host: SFTP server hostname/IP
            port: TCP port (default 22)
            username: SSH username
            password: Password (omit if using key auth)
            pkey: Paramiko PKey object *or* path to a private key file
            passphrase: Passphrase for the private key, if any
            known_hosts: Path to a known_hosts file to enforce host key checking
            allow_missing_host_keys: If True, automatically accept unknown host keys
            timeout: Socket timeout in seconds
            logger: Optional logger
        """
        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._pkey = pkey
        self._passphrase = passphrase
        self._known_hosts = known_hosts
        self._allow_missing_host_keys = allow_missing_host_keys
        self._timeout = timeout

        self._logger = logger or logging.getLogger(__name__)

        self._transport: Optional[paramiko.Transport] = None
        self._sftp_client: Optional[paramiko.SFTPClient] = None
        self._current_dir: str = "/"
        self._ssh_client = None
        self._chunk_size = 32768  # 32 KiB

    def _norm(self, path: str) -> str:
        if not path or path == ".":
            return self._current_dir or "/"
        if path.startswith("/"):
            return posixpath.normpath(path)
        base = self._current_dir or "/"
        return posixpath.normpath(posixpath.join(base, path))

    def _ensure_connected(self) -> paramiko.SFTPClient:
        if not self._sftp_client:
            raise ConnectionError("Not connected. Call connect() first.")
        self.connect()
        return self._sftp_client

    def _load_pkey(
        self, key: Union[str, paramiko.PKey], passphrase: Optional[str]
    ) -> paramiko.PKey:
        if isinstance(key, paramiko.PKey):
            return key
        # Try the common key types
        loaders = [
            paramiko.RSAKey.from_private_key_file,
            paramiko.ECDSAKey.from_private_key_file,
            paramiko.Ed25519Key.from_private_key_file,
            paramiko.DSSKey.from_private_key_file,
        ]
        last_err = None
        for loader in loaders:
            try:
                return loader(key, password=passphrase)
            except Exception as e:  # try next
                last_err = e
        raise last_err or ValueError("Unsupported private key format")

    def connect(self) -> bool:
        try:
            ssh_client = paramiko.SSHClient()
            if self._known_hosts:
                ssh_client.load_host_keys(self._known_hosts)
            else:
                ssh_client.load_system_host_keys()
            if self._allow_missing_host_keys:
                ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            pkey_obj: Optional[paramiko.PKey] = None
            if self._pkey:
                pkey_obj = self._load_pkey(self._pkey, self._passphrase)

            ssh_client.connect(
                hostname=self._host,
                port=self._port,
                username=self._username,
                password=self._password,
                pkey=pkey_obj,
                look_for_keys=False,
                allow_agent=False,
                timeout=self._timeout,
                banner_timeout=self._timeout,
                auth_timeout=self._timeout,
            )

            self._transport = ssh_client.get_transport()
            if not self._transport:
                raise RuntimeError("No transport established")
            self._transport.set_keepalive(30)

            self._sftp_client = ssh_client.open_sftp()
            self._current_dir = self._sftp_client.getcwd() or "/"
            self._logger.info("Connected to SFTP %s", self._host)
            # Keep a reference to client so it's not GC'd
            self._ssh_client = ssh_client  # type: ignore[attr-defined]
            return True
        except Exception as e:
            self._logger.error("Failed to connect to SFTP %s: %s", self._host, e)
            with suppress(Exception):
                if hasattr(self, "_ssh_client") and self._ssh_client:
                    self._ssh_client.close()
            self._transport = None
            self._sftp_client = None
            return False

    def disconnect(self) -> None:
        with suppress(Exception):
            if self._sftp_client:
                self._sftp_client.close()
        with suppress(Exception):
            if self._transport:
                self._transport.close()
        with suppress(Exception):
            if hasattr(self, "_ssh_client") and self._ssh_client:
                self._ssh_client.close()
        self._sftp_client = None
        self._transport = None
        self._logger.info("Disconnected from SFTP")

    def __enter__(self) -> "SFTPClient":
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.disconnect()

    def pwd(self) -> str:
        sftp_client = self._ensure_connected()
        self._current_dir = sftp_client.getcwd() or self._current_dir
        return self._current_dir

    def cwd(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        try:
            dest = self._norm(path)
            sftp_client.chdir(dest)
            self._current_dir = sftp_client.getcwd() or dest
            return True
        except Exception as e:
            self._logger.error("Failed to change directory to %s: %s", path, e)
            return False

    def listdir(self, path: str = ".") -> List[str]:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            return [e.filename for e in sftp_client.listdir_attr(full)]
        except Exception as e:
            self._logger.error("Failed to list %s: %s", full, e)
            return []

    def listdir_detailed(self, path: str = ".") -> List[str]:
        """POSIX-like long listing strings based on SFTPAttributes."""
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            out: List[str] = []
            for a in sftp_client.listdir_attr(full):
                mode = stat.filemode(a.st_mode)
                mtime = datetime.fromtimestamp(a.st_mtime, tz=timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%SZ"
                )
                out.append(
                    f"{mode} {a.st_uid}:{a.st_gid} {a.st_size:>10} {mtime} {a.filename}"
                )
            return out
        except Exception as e:
            self._logger.error("Failed to get detailed listing for %s: %s", full, e)
            return []

    def is_dir(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            return stat.S_ISDIR(sftp_client.stat(full).st_mode)
        except IOError:
            return False

    def is_file(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            return stat.S_ISREG(sftp_client.stat(full).st_mode)
        except IOError:
            return False

    def exists(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            sftp_client.stat(full)
            return True
        except IOError:
            return False

    def mkdir(self, path: str, mode: int = 0o755) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            sftp_client.mkdir(full, mode=mode)
            self._logger.info("Created directory: %s", full)
            return True
        except IOError as e:
            self._logger.error("Failed to create directory %s: %s", full, e)
            return False

    def makedirs(self, path: str, mode: int = 0o755) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path).lstrip("/")
        if not full:
            return True
        cur = "/"
        try:
            for part in full.split("/"):
                cur = posixpath.join(cur, part)
                with suppress(Exception):
                    sftp_client.mkdir(cur, mode=mode)
            return True
        except IOError as e:
            self._logger.error("Failed to create directories %s: %s", path, e)
            return False

    def rmdir(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            sftp_client.rmdir(full)
            self._logger.info("Removed directory: %s", full)
            return True
        except IOError as e:
            self._logger.error("Failed to remove directory %s: %s", full, e)
            return False

    def remove(self, path: str) -> bool:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            sftp_client.remove(full)
            self._logger.info("Removed file: %s", full)
            return True
        except IOError as e:
            self._logger.error("Failed to remove file %s: %s", full, e)
            return False

    def rename(self, old_path: str, new_path: str) -> bool:
        sftp_client = self._ensure_connected()
        src = self._norm(old_path)
        dst = self._norm(new_path)
        try:
            try:
                sftp_client.remove(dst)
            except IOError:  # ignore if it doesn't exist
                pass
            sftp_client.rename(src, dst)
            self._logger.info("Renamed %s to %s", src, dst)
            return True
        except IOError as e:
            self._logger.error("Failed to rename %s to %s: %s", src, dst, e)
            return False

    def download_file(
        self, remote_path: str, local_path: str, *, callback: ProgressCb = None
    ) -> bool:
        sftp_client = self._ensure_connected()
        src = self._norm(remote_path)
        try:
            local_dir = os.path.dirname(os.path.abspath(local_path))
            if local_dir:
                os.makedirs(local_dir, exist_ok=True)
            size = None
            with suppress(Exception):
                size = sftp_client.stat(src).st_size
            sftp_client.get(
                src,
                local_path,
                callback=(lambda x, y: callback(x, size or y)) if callback else None,
            )
            self._logger.info("Downloaded %s -> %s", src, local_path)
            return True
        except Exception as e:
            self._logger.error("Failed to download %s: %s", src, e)
            return False

    def download_large_file(
        self, remote_path: str, local_path: str, *, callback: ProgressCb = None
    ) -> bool:
        """
        Robust streaming download via Paramiko SFTPClient.
        - Streams in chunks to avoid large memory usage.
        - Uses a .part temp file then atomically renames to the final path.
        - Enables keepalive on the underlying Transport to reduce server timeouts.
        - Calls callback(transferred, total) if provided.
        """
        sftp_client = self._ensure_connected()
        src = self._norm(remote_path)

        # ensure local dir exists
        try:
            local_dir = os.path.dirname(os.path.abspath(local_path))
            if local_dir:
                os.makedirs(local_dir, exist_ok=True)
        except Exception:
            self._logger.exception(
                "Failed creating local directories for %s", local_path
            )
            return False

        # try to determine remote size
        size = None
        with suppress(Exception):
            size = sftp_client.stat(src).st_size

        # set keepalive on transport (helps with long downloads)
        try:
            transport = sftp_client.get_transport()
            if transport is not None:
                # send a keepalive every 30 seconds (tweakable)
                transport.set_keepalive(30)
        except Exception:
            # Not fatal, but log for debugging
            self._logger.debug(
                "Could not set keepalive on transport for %s", src, exc_info=True
            )

        tmp_fd = None
        tmp_path = local_path + ".part"

        transferred = 0
        try:
            # Open remote file (streamed)
            with sftp_client.open(src, "rb") as remote_fh:
                # Create temporary local file
                # Use os.open/os.fdopen to reduce race conditions on some platforms
                tmp_dir = os.path.dirname(tmp_path) or "."
                fd, tmp_fd_path = tempfile.mkstemp(prefix=".download-", dir=tmp_dir)
                tmp_fd = os.fdopen(fd, "wb")

                # Stream loop
                while True:
                    chunk = remote_fh.read(self._chunk_size)
                    if not chunk:
                        break
                    tmp_fd.write(chunk)
                    transferred += len(chunk)

                    # optionally flush periodically (comment/uncomment depending on perf)
                    # tmp_fd.flush()
                    # os.fsync(tmp_fd.fileno())

                    if callback:
                        try:
                            # follow paramiko callback convention: (transferred, total)
                            callback(transferred, size)
                        except Exception:
                            # do not fail download because of progress callback bug
                            self._logger.debug(
                                "Progress callback raised", exc_info=True
                            )

                tmp_fd.close()
                tmp_fd = None

                # set mtime to match remote file (best-effort)
                try:
                    remote_attrs = sftp_client.stat(src)
                    mtime = remote_attrs.st_mtime
                    os.utime(tmp_fd_path, (mtime, mtime))
                except Exception:
                    # ignore if we can't get/set timestamps
                    pass

                # atomically move temp file to destination
                os.replace(tmp_fd_path, local_path)

            self._logger.info(
                "Downloaded %s -> %s (bytes=%d)", src, local_path, transferred
            )
            return True

        except Exception as e:
            self._logger.error("Failed to download %s: %s", src, e, exc_info=True)
            # cleanup temp file
            try:
                if tmp_fd is not None:
                    tmp_fd.close()
            except Exception:
                pass
            with suppress(Exception):
                os.remove(tmp_fd_path)
            return False

    def upload_file(
        self,
        local_path: str,
        remote_path: str,
        *,
        callback: ProgressCb = None,
        mkdirs: bool = True,
    ) -> bool:
        sftp_client = self._ensure_connected()
        dst = self._norm(remote_path)
        try:
            # Ensure remote directory exists
            rdir = posixpath.dirname(dst)
            if mkdirs and rdir and rdir != "/" and not self.is_dir(rdir):
                if not self.makedirs(rdir):
                    return False
            size = None
            with suppress(Exception):
                size = os.path.getsize(local_path)
            sftp_client.put(
                local_path,
                dst,
                callback=(lambda x, y: callback(x, size or y)) if callback else None,
            )
            self._logger.info("Uploaded %s -> %s", local_path, dst)
            return True
        except Exception as e:
            self._logger.error("Failed to upload %s to %s: %s", local_path, dst, e)
            return False

    def get_file_size(self, path: str) -> Optional[int]:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            return int(sftp_client.stat(full).st_size)
        except IOError:
            return None

    def get_file_timestamp(self, path: str) -> Optional[datetime]:
        sftp_client = self._ensure_connected()
        full = self._norm(path)
        try:
            ts = sftp_client.stat(full).st_mtime
            return datetime.fromtimestamp(ts, tz=timezone.utc)
        except IOError:
            return None

    def walk(self, path: str = ".") -> Iterator[Tuple[str, List[str], List[str]]]:
        sftp_client = self._ensure_connected()
        start = self._norm(path)
        try:
            entries = sftp_client.listdir_attr(start)
            dirs = [e.filename for e in entries if stat.S_ISDIR(e.st_mode)]
            files = [e.filename for e in entries if stat.S_ISREG(e.st_mode)]
            yield start, dirs, files
            for d in dirs:
                yield from self.walk(posixpath.join(start, d))
        except Exception as e:
            self._logger.error("Error walking directory %s: %s", start, e)

    def sync_download(self, remote_dir: str, local_dir: str) -> bool:
        try:
            ok = True
            for current_dir, _subdirs, files in self.walk(remote_dir):
                rel = posixpath.relpath(current_dir, self._norm(remote_dir))
                local_current = (
                    local_dir if rel == "." else os.path.join(local_dir, rel)
                )
                os.makedirs(local_current, exist_ok=True)
                for fname in files:
                    rfile = posixpath.join(current_dir, fname)
                    lfile = os.path.join(local_current, fname)
                    if not self.download_file(rfile, lfile):
                        ok = False
            return ok
        except Exception as e:
            self._logger.error(
                "Error syncing download %s -> %s: %s", remote_dir, local_dir, e
            )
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

    client = SFTPClient(host, port, username, password)
    with client as sftp_client:
        print("Current directory:", sftp_client.pwd())
        print("Root listing:", sftp_client.listdir("/"))
        print("Root detailed:", sftp_client.listdir_detailed("/"))
        print("Downloading File:")
        sftp_client.download_large_file(
            "/marketo/activities/activities_daily_09-21-2025.csv",
            "activities_daily_09-21-2025.csv",
        )
        print("Test complete.")
