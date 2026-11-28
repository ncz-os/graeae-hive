"""Stable operation identity for a control-plane requeue of one observed job generation."""

import hashlib
import json


def requeue_operation_id(job_id: str, status: str, retry_count: int) -> str:
    identity = json.dumps(["cp-requeue-v2", job_id, status, retry_count], separators=(",", ":"))
    return hashlib.sha256(identity.encode()).hexdigest()
