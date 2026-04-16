#!/usr/bin/env python3
import re
from setuptools import setup, find_packages
from pathlib import Path

wheel_build_temp = "wheel_build_temp"
here = Path(__file__).parent.resolve()

# Long description
long_description = (here / "README.md").read_text(encoding="utf-8") if (here / "README.md").exists() else ""

# Version
version_file = here / wheel_build_temp / "insights_core" / "__init__.py"
if version_file.exists():
    content = version_file.read_text()
    match = re.search(r"^__version__ = ['\"]([^'\"]+)['\"]", content, re.M)
    __version__ = match.group(1) if match else "0.1.0"
else:
    __version__ = "0.1.0"


# Requirements
def read_requirements(file, default=None):
    path = here / file
    if path.exists():
        return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if
                line.strip() and not line.startswith("#")]
    return default or []


install_requires = read_requirements("requirements.txt", [
    "pandas>=1.3.0",
    "numpy>=1.21.0",
    "pyspark>=3.2.0",
    "delta-spark>=2.0.0",
    "azure-keyvault-secrets>=4.3.0",
    "azure-identity>=1.7.0",
    "pyyaml>=5.4.0",
    "google-analytics-data>=0.16.0",
    "google-ads>=21.0.0",
    "googleads>=46.0.0",
])

setup(
    name="insights_core",
    version=__version__,
    author="Anuj Chauhan",
    author_email="anuj.chauhan@particle41.com",
    description="Data insights package for GA4, GAM, and other data sources data injection and processing.",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/Broadcastmed-LLC-DBA-Conexiant/insights360-source",
    packages=find_packages(where=wheel_build_temp),
    package_dir={"": wheel_build_temp},
    include_package_data=True,
    package_data={"": ["*.py", "*.json", "*.yaml", "*.yml", "*.txt", "*.md", "*.sql"],
                  "insights_core.config": ["*.json", "*.yaml", "*.yml"]},
    python_requires=">=3.11",
    install_requires=install_requires,
    zip_safe=False,
    platforms=["any"],
)
