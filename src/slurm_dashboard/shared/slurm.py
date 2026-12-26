"""Slurm identities shared by the Agent and its lifecycle controller."""

import hashlib


def renewal_submission_token(predecessor_job_id: str) -> str:
    digest = hashlib.sha256(predecessor_job_id.encode("ascii")).hexdigest()[:16]
    return f"renew-{digest}"
