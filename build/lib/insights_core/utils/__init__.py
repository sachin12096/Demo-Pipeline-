"""
Utility modules for common functionality.

Available utilities:
- spark_builder: Spark session creation and configuration
- logger: Logging utilities and configuration
- key_vault: Azure Key Vault access utilities
"""

try:
    from .spark_builder import *
    from .logger import *
    from .key_vault import *
except ImportError:
    # Handle missing dependencies gracefully
    pass

__all__ = [
    # Export all public names from utility modules
    # These will be populated based on what's actually defined in your utility files
]
