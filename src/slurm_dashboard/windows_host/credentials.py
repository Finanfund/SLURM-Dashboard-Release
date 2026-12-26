"""First-run local credentials without import-time writes."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import stat
import tempfile
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class HostCredentials:
    access_password: str
    session_secret: str


class CredentialRepository:
    def __init__(self, path: Path) -> None:
        self._path = path

    def load(self) -> HostCredentials | None:
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return None
        password = raw.get("access_password") if isinstance(raw, dict) else None
        secret = raw.get("session_secret") if isinstance(raw, dict) else None
        if (
            not isinstance(password, str)
            or not isinstance(secret, str)
            or not password
            or not secret
        ):
            return None
        return HostCredentials(password, secret)

    def load_or_create(
        self,
        *,
        access_password: str | None,
        session_secret: str | None,
    ) -> HostCredentials:
        credentials, _created = self.load_or_create_with_status(
            access_password=access_password,
            session_secret=session_secret,
        )
        return credentials

    def load_or_create_with_status(
        self,
        *,
        access_password: str | None,
        session_secret: str | None,
    ) -> tuple[HostCredentials, bool]:
        existing = self.load()
        credentials = HostCredentials(
            access_password=(
                access_password or (existing.access_password if existing else _new_secret())
            ),
            session_secret=(
                session_secret or (existing.session_secret if existing else _new_secret())
            ),
        )
        if existing != credentials:
            self._atomic_write(credentials)
        return credentials, existing is None

    def _atomic_write(self, credentials: HostCredentials) -> None:
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.",
            suffix=".tmp",
            dir=self._path.parent,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(asdict(credentials), handle, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self._path)
            with suppress(OSError):
                os.chmod(self._path, stat.S_IRUSR | stat.S_IWUSR)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_name)
            raise


_SCRYPT_N = 2**14
_SCRYPT_R = 8
_SCRYPT_P = 1
_SCRYPT_DKLEN = 32


@dataclass(frozen=True, slots=True)
class RemoteCredentials:
    session_secret: str
    auth_generation: int
    password_salt_b64: str
    password_digest_b64: str
    algorithm: str = "scrypt-v1"


class RemoteCredentialRepository:
    """Persist one hashed remote password and a session-generation fence."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def load(self) -> RemoteCredentials | None:
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return None
        if not isinstance(raw, dict):
            return None
        try:
            credentials = RemoteCredentials(
                session_secret=str(raw["session_secret"]),
                auth_generation=int(raw["auth_generation"]),
                password_salt_b64=str(raw["password_salt_b64"]),
                password_digest_b64=str(raw["password_digest_b64"]),
                algorithm=str(raw["algorithm"]),
            )
            salt = base64.b64decode(credentials.password_salt_b64, validate=True)
            digest = base64.b64decode(credentials.password_digest_b64, validate=True)
        except (KeyError, TypeError, ValueError):
            return None
        if (
            credentials.algorithm != "scrypt-v1"
            or len(credentials.session_secret) < 32
            or credentials.auth_generation < 1
            or len(salt) != 16
            or len(digest) != _SCRYPT_DKLEN
        ):
            return None
        return credentials

    def load_or_create(
        self, password: str, *, session_secret: str | None = None
    ) -> RemoteCredentials:
        existing = self.load()
        if existing is not None:
            if not self.verify_password(password):
                return self.set_password(password)
            return existing
        return self._write_password(password, generation=1, session_secret=session_secret)

    def set_password(self, password: str) -> RemoteCredentials:
        existing = self.load()
        generation = 1 if existing is None else existing.auth_generation + 1
        session_secret = None if existing is None else existing.session_secret
        return self._write_password(password, generation=generation, session_secret=session_secret)

    def verify_password(self, password: str) -> bool:
        credentials = self.load()
        if credentials is None:
            return False
        salt = base64.b64decode(credentials.password_salt_b64, validate=True)
        expected = base64.b64decode(credentials.password_digest_b64, validate=True)
        return hmac.compare_digest(_derive_password(password, salt), expected)

    def auth_generation(self) -> int:
        credentials = self.load()
        return 0 if credentials is None else credentials.auth_generation

    def _write_password(
        self,
        password: str,
        *,
        generation: int,
        session_secret: str | None,
    ) -> RemoteCredentials:
        if not 8 <= len(password) <= 256:
            raise ValueError("remote password must contain between 8 and 256 characters")
        salt = secrets.token_bytes(16)
        credentials = RemoteCredentials(
            session_secret=session_secret or _new_secret(),
            auth_generation=generation,
            password_salt_b64=base64.b64encode(salt).decode("ascii"),
            password_digest_b64=base64.b64encode(_derive_password(password, salt)).decode("ascii"),
        )
        self._atomic_write(credentials)
        return credentials

    def _atomic_write(self, credentials: RemoteCredentials) -> None:
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.", suffix=".tmp", dir=self._path.parent
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(asdict(credentials), handle, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_name, self._path)
            with suppress(OSError):
                os.chmod(self._path, stat.S_IRUSR | stat.S_IWUSR)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temporary_name)
            raise


def _derive_password(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
        dklen=_SCRYPT_DKLEN,
    )


def _new_secret() -> str:
    return secrets.token_urlsafe(32)
