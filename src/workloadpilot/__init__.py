"""WorkloadPilot — Python-first, Kubernetes-native batch workflow orchestration platform."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("workloadpilot")
except PackageNotFoundError:  # pragma: no cover - fallback for uninstalled source
    __version__ = "0.1.0"

__all__ = ["__version__"]
