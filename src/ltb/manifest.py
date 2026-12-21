"""Content-addressed build manifest (principles P1 and P3).

The digest covers inputs, code and parameters, and deliberately excludes the
run ID and the timestamp: identical work over identical inputs yields the
same artifact identity.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class DatasetVersion:
    namespace: str
    name: str
    version: str

    @property
    def ref(self) -> str:
        return f"{self.namespace}/{self.name}@{self.version}"


@dataclass(frozen=True)
class BuildManifest:
    artifact: str
    artifact_version: str
    job_namespace: str
    job_name: str
    run_id: str
    inputs: tuple[DatasetVersion, ...]
    code_ref: str
    params: dict[str, Any] = field(default_factory=dict)
    built_at: str = ""

    def canonical(self) -> bytes:
        body = asdict(self)
        body.pop("built_at")
        body.pop("run_id")
        body["inputs"] = sorted(
            [asdict(i) for i in self.inputs], key=lambda d: (d["namespace"], d["name"])
        )
        return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()

    @property
    def digest(self) -> str:
        return "sha256:" + hashlib.sha256(self.canonical()).hexdigest()

    def write(self, path: str | Path) -> None:
        body = asdict(self)
        body["digest"] = self.digest
        Path(path).write_text(json.dumps(body, indent=2, sort_keys=True))

    @classmethod
    def read(cls, path: str | Path) -> BuildManifest:
        """Load a manifest and refuse it if its claimed digest does not match."""
        body = json.loads(Path(path).read_text())
        claimed = body.pop("digest", None)
        body["inputs"] = tuple(DatasetVersion(**i) for i in body["inputs"])
        manifest = cls(**body)
        if claimed != manifest.digest:
            raise ValueError(
                f"manifest digest mismatch: file claims {claimed}, content is {manifest.digest}"
            )
        return manifest
