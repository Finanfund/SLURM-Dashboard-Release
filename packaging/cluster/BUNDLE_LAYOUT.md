# Offline Linux cluster bundle

This directory describes the immutable bundle staged to a servicelow node. It
is built on a trusted connected machine, copied as one artifact, verified on
the target node, and activated below:

```text
/var/tmp/$UID/slurm-dashboard-local/releases/<release-id>/
├── app/                         # slurm_dashboard source tree
├── vendor/                      # offline third-party wheels/site packages
├── runtime/
│   └── bin/python3              # embedded compatible CPython, not Conda
├── bin/slurm-dashboard-agent    # launcher from this directory
├── RELEASE.json
└── manifest.json                # SHA-256 file inventory
```

Mutable state is never written into the release: it remains below the
node-local runtime root's `state/`, `outbox/`, `checkpoints/`, and `logs/`
directories. The bundle must not rely on a user home directory, Conda, network
access, or a system Python. It is not a deployment instruction: no staging or
submission is performed by these files.

Run `scripts/cluster/create_bundle_manifest.py` after assembly and
`scripts/cluster/verify_bundle_manifest.py` on the target node before setting
an active release pointer.

The assembler accepts either an already-extracted CPython tree or the verified
python-build-standalone tar archive. It extracts archives into a temporary local
directory, rejects traversal and special-file entries, checks for
`runtime/bin/python3`, and only then atomically publishes the output directory.

The production launcher derives the numeric UID with `id -u` (it does not
depend on an exported Bash `UID`). The agent listens on `0.0.0.0:28765` by
default for the proven management-to-compute tunnel topology. Every HTTP
request still requires the release capability token, and every non-health
request also carries the expected agent-instance identity. The token is read
from the node-local, mode-0600 `state/release-token` file by default and is
never stored in the immutable bundle.
