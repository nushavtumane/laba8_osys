"""S3 storage benchmark package comparing s3fs, goofys, and native boto3."""

from s3bench.base import S3RunnerBase, S3RunResult
from s3bench.workloads import WORKLOADS, WorkloadSpec, get_workloads

__all__ = [
    "S3RunnerBase",
    "S3RunResult",
    "WORKLOADS",
    "WorkloadSpec",
    "get_workloads",
]
