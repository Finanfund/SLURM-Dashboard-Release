"""Slurm display IDs shared by collection and read-only history routes."""

import re

JOB_ID_RE = re.compile(r"^\d+(?:_(?:\d+|\[\d+(?:[-,:]\d+)*(?:%\d+)?\]))?(?:\+\d+)?$")


def is_grouped_array(job_id: str) -> bool:
    return bool(JOB_ID_RE.fullmatch(job_id) and "_[" in job_id)
