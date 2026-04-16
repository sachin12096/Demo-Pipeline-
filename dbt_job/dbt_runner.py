import os, sys, shutil, datetime, subprocess
from dataclasses import dataclass, field
from typing import List, Optional


def getenv_or_default(var_name: str, default_val):
    value = os.getenv(var_name)
    if value is None:
        return default_val
    if isinstance(default_val, int):
        try:
            return int(value)
        except ValueError:
            return default_val
    if isinstance(default_val, bool):
        return value.lower() in ("true", "1", "yes")
    return value


@dataclass
class DbtJobConfig:
    project_dir: str = field(
        default_factory=lambda: getenv_or_default(
            "DBT_PROJECT_DIR", "/insights360-source/dbt_job/dbt"
        )
    )
    parent_dir: str = field(
        default_factory=lambda: getenv_or_default(
            "DBT_PARENT_DIR", "/insights360-source/dbt_job"
        )
    )
    env: str = field(default_factory=lambda: getenv_or_default("DBT_ENV", "dev"))
    models: str = field(
        default_factory=lambda: getenv_or_default("DBT_MODELS", "silver.*")
    )
    run_mode: str = field(
        default_factory=lambda: getenv_or_default("DBT_RUN_MODE", "incremental")
    )
    run_deps: bool = field(
        default_factory=lambda: getenv_or_default("DBT_RUN_DEPS", True)
    )
    run_seeds: bool = field(
        default_factory=lambda: getenv_or_default("DBT_RUN_SEEDS", False)
    )
    run_tests: bool = field(
        default_factory=lambda: getenv_or_default("DBT_RUN_TESTS", True)
    )
    threads: Optional[int] = field(
        default_factory=lambda: getenv_or_default("DBT_THREADS", None)
    )
    echo_commands: bool = field(
        default_factory=lambda: getenv_or_default("DBT_ECHO_COMMANDS", True)
    )
    dbt_profile: Optional[str] = None
    dbt_target: Optional[str] = None
    dbt_bronze_schema: Optional[str] = None
    dbt_silver_schema: Optional[str] = None
    dbt_gold_schema: Optional[str] = None
    target_artifacts_dir: Optional[str] = field(
        default_factory=lambda: getenv_or_default("DBT_TARGET_PATH", None)
    )
    log_path: Optional[str] = field(
        default_factory=lambda: getenv_or_default("DBT_LOG_PATH", None)
    )


class DbtRunner:
    def __init__(self, cfg: DbtJobConfig):
        self.cfg = cfg
        self._set_env_profile_target()
        self._ensure_paths()
        self.env = os.environ.copy()
        self.env["DBT_BRONZE_SCHEMA"] = self.cfg.dbt_bronze_schema
        self.env["DBT_SILVER_SCHEMA"] = self.cfg.dbt_silver_schema
        self.env["DBT_GOLD_SCHEMA"] = self.cfg.dbt_gold_schema

        ts = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        default_art_root = os.path.join(self.cfg.parent_dir, "artifacts")
        self.artifacts_out = os.path.join(
            self.cfg.target_artifacts_dir or default_art_root, ts
        )
        self.log_path = os.path.join(self.cfg.parent_dir, "logs")
        self.target_artifacts_dir = os.path.join(self.cfg.parent_dir, "target")
        os.makedirs(self.artifacts_out, exist_ok=True)
        os.makedirs(self.log_path, exist_ok=True)
        os.makedirs(self.target_artifacts_dir, exist_ok=True)

        self._dbt_py_cli = None
        try:
            from dbt.cli.main import dbtRunner as _dbtRunner
            from dbt.cli.main import dbtRunnerResult  # noqa: F401 (type)

            self._dbt_py_cli = _dbtRunner()
        except Exception:
            self._dbt_py_cli = None

    def _set_env_profile_target(self):
        env = self.cfg.env.lower()
        if env in ("dev", "prod"):
            self.cfg.dbt_profile = "lakehouse"
        elif env == "local":
            self.cfg.dbt_profile = "local"
        else:
            raise ValueError(
                "Unknown environment: choose from 'dev', 'prod', or 'local'."
            )

        if env == "prod":
            self.cfg.dbt_bronze_schema = "bronze_prod"
            self.cfg.dbt_silver_schema = "silver_prod"
            self.cfg.dbt_gold_schema = "gold_prod"
        else:
            self.cfg.dbt_bronze_schema = "bronze_dev"
            self.cfg.dbt_silver_schema = "silver_dev"
            self.cfg.dbt_gold_schema = "gold_dev"

        if self.cfg.models.startswith("silver"):
            self.cfg.dbt_target = "silver"
        elif self.cfg.models.startswith("gold"):
            self.cfg.dbt_target = "gold"

    def orchestrate(self):
        if self.cfg.run_deps:
            self.deps()
        if self.cfg.run_seeds:
            self.seed()
        self.run()
        if self.cfg.run_tests:
            self.test()
        self.save_artifacts()

    def deps(self):
        self._invoke_dbt(
            [
                "deps",
                "--log-path",
                self.log_path,
                "--target-path",
                self.target_artifacts_dir,
            ]
        )

    def seed(self):
        cmd = [
            "seed",
            "--target-path",
            self.target_artifacts_dir,
            "--log-path",
            self.log_path,
        ]
        if self.cfg.threads:
            cmd += ["--threads", str(self.cfg.threads)]
        self._invoke_dbt(cmd)

    def run(self):
        cmd = [
            "run",
            "--project-dir",
            self.cfg.project_dir,
            "--profiles-dir",
            self.cfg.project_dir,
            "--profile",
            self.cfg.dbt_profile,
            "--target",
            self.cfg.dbt_target,
            "--select",
            self.cfg.models,
            "--target-path",
            self.target_artifacts_dir,
            "--log-path",
            self.log_path,
        ]
        if self.cfg.run_mode.lower() in {"full", "full_refresh", "full-refresh"}:
            cmd.append("--full-refresh")
        if self.cfg.threads:
            cmd += ["--threads", str(self.cfg.threads)]
        self._invoke_dbt(cmd)

    def test(self):
        cmd = [
            "test",
            "--project-dir",
            self.cfg.project_dir,
            "--profiles-dir",
            self.cfg.project_dir,
            "--profile",
            self.cfg.dbt_profile,
            "--target",
            self.cfg.dbt_target,
            "--select",
            self.cfg.models,
            "--target-path",
            self.cfg.target_artifacts_dir
            or os.path.join(self.cfg.parent_dir, "target"),
            "--log-path",
            self.cfg.log_path or os.path.join(self.cfg.parent_dir, "logs"),
        ]
        if self.cfg.threads:
            cmd += ["--threads", str(self.cfg.threads)]
        self._invoke_dbt(cmd)

    def _invoke_dbt(self, cmd: List[str]):
        if self.cfg.echo_commands:
            print(f"[dbt] {' '.join(cmd)}")
        if self._dbt_py_cli is not None:
            res = self._dbt_py_cli.invoke(
                cmd, env=self.env, parent_dir=self.cfg.parent_dir
            )
            return res
        else:
            full_cmd = ["dbt"] + cmd
            proc = subprocess.run(
                full_cmd,
                cwd=self.cfg.parent_dir,
                env=self.env,
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                sys.stderr.write(proc.stderr or "")
                raise RuntimeError(f"dbt command failed: {' '.join(full_cmd)}")
            else:
                print(proc.stdout or "")
                return proc

    def save_artifacts(self):
        target_dir = os.path.join(self.cfg.parent_dir, "target")
        if not os.path.isdir(target_dir):
            print(f"[dbt] No target dir found at {target_dir}; skipping artifact copy.")
            return

        to_copy = [
            "manifest.json",
            "run_results.json",
            "catalog.json",
            "sources.json",
            "logs",
        ]
        copied = []
        for name in to_copy:
            src = os.path.join(target_dir, name)
            if os.path.exists(src):
                dst = os.path.join(self.artifacts_out, name)
                if os.path.isdir(src):
                    shutil.copytree(src, dst, dirs_exist_ok=True)
                else:
                    shutil.copy2(src, dst)
                copied.append(name)

        print(
            f"[dbt] Artifacts copied to: {self.artifacts_out}  -> {', '.join(copied) if copied else 'none'}"
        )

    def _ensure_paths(self):
        for p in [self.cfg.project_dir, self.cfg.parent_dir]:
            if not os.path.isdir(p):
                raise FileNotFoundError(f"Path not found: {p}")


if __name__ == "__main__":
    cfg = DbtJobConfig(
        project_dir="/insights360-source/dbt_job/dbt",
        parent_dir="/insights360-source/dbt_job",
        env=getenv_or_default("DBT_ENV", "local"),
        models=getenv_or_default("DBT_MODELS", "gold"),
        run_mode="incremental",
        threads=4,
    )
    runner = DbtRunner(cfg)
    runner.orchestrate()
