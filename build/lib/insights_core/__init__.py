"""
insights_core - Data insights package for analytics and data processing

This package provides tools for data loading, processing, and analytics
with support for GA4, GAM, and Delta Lake operations.

Main modules:
- bronze.loader: Data loaders for GA4 and GAM
- deltalake: Delta Lake operations and utilities
- utils: Common utilities for Spark, logging, and Key Vault access
- config: Configuration files for various data sources
"""

__version__ = "0.1.0"
__author__ = "Particle41"
__email__ = "anuj.chauhan@particle41.com"


# Package metadata
__all__ = [
    # Metadata
    "__version__",
    "__author__",
    "__email__",
]


# Optional: Add package-level convenience functions
def get_version():
    """Return the package version."""
    return __version__


def list_loaders():
    """List available data loaders."""
    return ["GA4Loader", "GAMLoader"]
