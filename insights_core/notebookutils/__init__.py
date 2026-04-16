import os
import shutil

class _FS:
    def exists(self, path):
        path = path.replace("file:", "")
        return os.path.exists(path)

    def mkdirs(self, path):
        path = path.replace("file:", "")
        os.makedirs(path, exist_ok=True)

    def cp(self, src, dst, recurse=False):
        src = src.replace("file:", "")
        dst = dst.replace("file:", "")
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)

    def rm(self, path, recurse=False):
        path = path.replace("file:", "")
        if os.path.isdir(path) and recurse:
            shutil.rmtree(path, ignore_errors=True)
        elif os.path.isfile(path):
            os.remove(path)

    def head(self, path, max_bytes=65536):
        path = path.replace("file:", "")
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            return f.read(max_bytes)

class _MSSparkUtils:
    fs = _FS()

mssparkutils = _MSSparkUtils()
