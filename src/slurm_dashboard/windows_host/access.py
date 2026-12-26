"""Authentication policy for trusted local and password-protected remote listeners."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class AccessSurface(StrEnum):
    LEGACY = "legacy"
    TRUSTED_LOCAL = "trusted_local"
    REMOTE_AUTHENTICATED = "remote_authenticated"
    INVALID = "invalid"


@dataclass(frozen=True, slots=True)
class AccessPolicy:
    """Select authentication from the listening socket, never the client address."""

    legacy_password: str | None = None
    trusted_local_port: int | None = None
    remote_authenticated_port: int | None = None
    verify_remote_password: Callable[[str], bool] | None = None
    remote_auth_generation: Callable[[], int] | None = None
    rotate_remote_password: Callable[[str], int] | None = None

    def __post_init__(self) -> None:
        legacy = self.legacy_password is not None
        dual_values = (
            self.trusted_local_port,
            self.remote_authenticated_port,
            self.verify_remote_password,
            self.remote_auth_generation,
            self.rotate_remote_password,
        )
        dual = all(value is not None for value in dual_values)
        if legacy == dual:
            raise ValueError("access policy must be exactly legacy or dual-listener")
        if dual:
            assert self.trusted_local_port is not None
            assert self.remote_authenticated_port is not None
            if self.trusted_local_port == self.remote_authenticated_port:
                raise ValueError("trusted and remote listener ports must differ")

    @classmethod
    def legacy(cls, password: str) -> AccessPolicy:
        if not password:
            raise ValueError("legacy access password must not be empty")
        return cls(legacy_password=password)

    @classmethod
    def dual_listener(
        cls,
        *,
        trusted_local_port: int,
        remote_authenticated_port: int,
        verify_remote_password: Callable[[str], bool],
        remote_auth_generation: Callable[[], int],
        rotate_remote_password: Callable[[str], int],
    ) -> AccessPolicy:
        return cls(
            trusted_local_port=trusted_local_port,
            remote_authenticated_port=remote_authenticated_port,
            verify_remote_password=verify_remote_password,
            remote_auth_generation=remote_auth_generation,
            rotate_remote_password=rotate_remote_password,
        )

    @property
    def is_dual_listener(self) -> bool:
        return self.legacy_password is None

    def surface(self, scope: Mapping[str, Any]) -> AccessSurface:
        if not self.is_dual_listener:
            return AccessSurface.LEGACY
        server = scope.get("server")
        if not isinstance(server, (tuple, list)) or len(server) < 2:
            return AccessSurface.INVALID
        try:
            port = int(server[1])
        except (TypeError, ValueError):
            return AccessSurface.INVALID
        if port == self.trusted_local_port:
            return AccessSurface.TRUSTED_LOCAL
        if port == self.remote_authenticated_port:
            return AccessSurface.REMOTE_AUTHENTICATED
        return AccessSurface.INVALID

    def is_authenticated(self, scope: Mapping[str, Any], session: Mapping[str, Any]) -> bool:
        surface = self.surface(scope)
        if surface is AccessSurface.TRUSTED_LOCAL:
            return True
        if surface is AccessSurface.LEGACY:
            return session.get("authenticated") is True
        if surface is not AccessSurface.REMOTE_AUTHENTICATED:
            return False
        return (
            session.get("authenticated") is True
            and session.get("auth_generation") == self.authentication_generation()
        )

    def verify_password(self, password: str) -> bool:
        if not self.is_dual_listener:
            assert self.legacy_password is not None
            return secrets_compare(password, self.legacy_password)
        assert self.verify_remote_password is not None
        return self.verify_remote_password(password)

    def authentication_generation(self) -> int:
        if not self.is_dual_listener:
            return 0
        assert self.remote_auth_generation is not None
        return self.remote_auth_generation()

    def change_remote_password(self, password: str) -> int:
        if not self.is_dual_listener:
            raise RuntimeError("remote password rotation requires dual-listener access")
        assert self.rotate_remote_password is not None
        return self.rotate_remote_password(password)

    def authenticate_session(self, session: dict[str, Any]) -> None:
        session.clear()
        session["authenticated"] = True
        if self.is_dual_listener:
            session["auth_generation"] = self.authentication_generation()


def secrets_compare(left: str, right: str) -> bool:
    import hmac

    return hmac.compare_digest(left, right)
