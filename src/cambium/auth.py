"""Secure provider API-key storage and fixed-profile launch support.

The production store has one path and one schema. The optional ``path``
arguments below exist only to make the module testable; the CLI never exposes
them and always uses :func:`auth_store_path`.

Keys are kept in memory only long enough to validate, serialize, or construct
the environment for a fixed launch profile. They are never included in
exceptions, representations, command arguments, or diagnostic output.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import pwd
import re
import secrets
import stat
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO, cast

from .jsonutil import reject_json_constant

AUTH_VERSION = 1
MAX_API_KEY_BYTES = 16 * 1024
MIN_API_KEY_BYTES = 5
AUTH_FILE_NAME = "auth.json"
AUTH_DIRECTORY_MODE = 0o700
AUTH_FILE_MODE = 0o600
PROVIDER_ID_PATTERN = r"[a-z0-9](?:[a-z0-9._-]{0,62}[a-z0-9])?"

_PROVIDER_ID_RE = re.compile(PROVIDER_ID_PATTERN + r"\Z")
_CREDENTIAL_NAME_RE = re.compile(
    r"(?:api|key|token|secret|password|passwd|credential|authorization|(?:^|_)auth(?:_|$))",
    re.IGNORECASE,
)
_TEMP_NAME_PREFIX = ".auth.json.tmp-"


class AuthError(Exception):
    """Base class for auth-store failures."""


class AuthStoreError(AuthError):
    """The store could not be read or written securely."""


class AuthStoreMissing(AuthStoreError):
    """The auth file is not present."""


class AuthSchemaError(AuthError, ValueError):
    """The auth file does not satisfy the exact schema."""


class JSONObject(dict[str, Any]):
    """JSON object that remembers duplicate keys before dict conversion hides them."""

    __slots__ = ("duplicate_keys",)

    def __init__(self, pairs: list[tuple[str, Any]]) -> None:
        values: dict[str, Any] = {}
        duplicate_keys: list[str] = []
        for key, value in pairs:
            if key in values:
                duplicate_keys.append(key)
            values[key] = value
        super().__init__(values)
        self.duplicate_keys = tuple(duplicate_keys)


@dataclass(frozen=True, slots=True, repr=False)
class ProviderCredential:
    """One provider credential. Its representation deliberately hides all fields."""

    provider: str
    api_key: str

    def __post_init__(self) -> None:
        validate_provider_id(self.provider)
        _validate_api_key(self.provider, self.api_key)


@dataclass(frozen=True, slots=True, repr=False)
class AuthDocument:
    """Validated auth document whose representation cannot expose credentials."""

    version: int
    providers: tuple[ProviderCredential, ...]

    def __post_init__(self) -> None:
        if type(self.version) is not int or self.version != AUTH_VERSION:
            raise AuthSchemaError("auth store version is unsupported")
        if not isinstance(self.providers, tuple):
            raise AuthSchemaError("auth store providers must be a tuple")

        names: set[str] = set()
        env_names: dict[str, str] = {}
        for credential in self.providers:
            if not isinstance(credential, ProviderCredential):
                raise AuthSchemaError("auth store contains an invalid provider")
            if credential.provider in names:
                raise AuthSchemaError(
                    f"provider {credential.provider!r} is duplicated in the auth store"
                )
            names.add(credential.provider)
            env_name = derived_env_name(credential.provider)
            previous = env_names.get(env_name)
            if previous is not None:
                raise AuthSchemaError(
                    f"provider {credential.provider!r} conflicts with provider {previous!r}"
                )
            env_names[env_name] = credential.provider

    @classmethod
    def empty(cls) -> AuthDocument:
        return cls(version=AUTH_VERSION, providers=())

    def provider_names(self) -> tuple[str, ...]:
        return tuple(credential.provider for credential in self.providers)

    def as_mapping(self) -> dict[str, dict[str, str]]:
        """Return the schema mapping for serialization or an atomic update."""
        return {
            credential.provider: {"api_key": credential.api_key} for credential in self.providers
        }


@dataclass(frozen=True, slots=True, repr=False)
class StoreMetadata:
    """Non-secret metadata observed for the fixed auth path."""

    path: Path
    directory_exists: bool = False
    directory_secure: bool = False
    directory_uid: int | None = None
    directory_mode: int | None = None
    file_exists: bool = False
    file_secure: bool = False
    file_uid: int | None = None
    file_mode: int | None = None
    file_nlink: int | None = None
    issue: str | None = None


def effective_home() -> Path:
    """Return the passwd home for the effective UID, never the ``HOME`` value."""
    try:
        record = pwd.getpwuid(os.geteuid())
    except KeyError as exc:
        raise AuthStoreError("could not resolve the effective user home") from exc
    if not record.pw_dir:
        raise AuthStoreError("the effective user has no home directory")
    return Path(record.pw_dir)


def auth_store_path() -> Path:
    """Return the only production auth-store path."""
    return effective_home() / ".local" / "share" / "cambium" / AUTH_FILE_NAME


def validate_provider_id(value: object) -> str:
    """Validate and return a provider identifier without echoing invalid input."""
    if not isinstance(value, str) or _PROVIDER_ID_RE.fullmatch(value) is None:
        raise AuthSchemaError("provider id is invalid")
    return value


def oauth_env_suffix(provider: str) -> str:
    """Normalize a provider id for CAMBIUM_OAUTH_* environment names."""
    return re.sub(r"[._-]+", "_", validate_provider_id(provider).upper())


def derived_env_name(provider: str) -> str:
    """Derive the sole authorized environment name for ``provider``."""
    return f"CAMBIUM_PROVIDER_{oauth_env_suffix(provider)}_API_KEY"


def is_credential_like_name(name: str) -> bool:
    """Return whether an environment name resembles a credential name."""
    return _CREDENTIAL_NAME_RE.search(name) is not None


def validate_derived_env_name(provider: str, env_name: object) -> str:
    """Require a provider mapping to use its canonical Cambium name."""
    expected = derived_env_name(provider)
    if not isinstance(env_name, str) or env_name != expected:
        raise AuthSchemaError(f"provider {provider!r} has an invalid environment mapping")
    return expected


def _validate_api_key(provider: str, value: object) -> str:
    if not isinstance(value, str):
        raise AuthSchemaError(f"provider {provider!r} api key is not a string")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise AuthSchemaError(f"provider {provider!r} api key is not valid UTF-8") from exc
    if not encoded:
        raise AuthSchemaError(f"provider {provider!r} api key is empty")
    if value.isspace():
        raise AuthSchemaError(f"provider {provider!r} api key is whitespace")
    if len(encoded) < MIN_API_KEY_BYTES:
        raise AuthSchemaError(f"provider {provider!r} api key is too short")
    if b"\x00" in encoded:
        raise AuthSchemaError(f"provider {provider!r} api key contains NUL")
    if len(encoded) > MAX_API_KEY_BYTES:
        raise AuthSchemaError(f"provider {provider!r} api key is too long")
    return value


def _check_duplicate_object(value: object, context: str) -> None:
    if isinstance(value, JSONObject) and value.duplicate_keys:
        if context == "auth store providers":
            duplicate = next(
                (key for key in value.duplicate_keys if _PROVIDER_ID_RE.fullmatch(key)),
                None,
            )
            if duplicate is not None:
                raise AuthSchemaError(f"provider {duplicate!r} is duplicated in the auth store")
        raise AuthSchemaError(f"{context} contains duplicate JSON fields")


def _validate_raw_document(raw: object) -> AuthDocument:
    if not isinstance(raw, Mapping):
        raise AuthSchemaError("auth store root must be an object")
    _check_duplicate_object(raw, "auth store root")
    if set(raw) != {"version", "providers"}:
        raise AuthSchemaError("auth store root must contain exactly version and providers")

    version = raw.get("version")
    if type(version) is not int or version != AUTH_VERSION:
        raise AuthSchemaError("auth store version is unsupported")

    raw_providers = raw.get("providers")
    if not isinstance(raw_providers, Mapping):
        raise AuthSchemaError("auth store providers must be an object")
    _check_duplicate_object(raw_providers, "auth store providers")

    credentials: list[ProviderCredential] = []
    for raw_provider, raw_entry in raw_providers.items():
        provider = validate_provider_id(raw_provider)
        if not isinstance(raw_entry, Mapping):
            raise AuthSchemaError(f"provider {provider!r} entry must be an object")
        _check_duplicate_object(raw_entry, f"provider {provider!r}")
        if set(raw_entry) != {"api_key"}:
            raise AuthSchemaError(f"provider {provider!r} entry must contain only api_key")
        credentials.append(ProviderCredential(provider, cast(str, raw_entry.get("api_key"))))

    credentials.sort(key=lambda credential: credential.provider)
    return AuthDocument(version=version, providers=tuple(credentials))


def parse_document(data: bytes) -> AuthDocument:
    """Decode and validate one complete UTF-8 auth document."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise AuthSchemaError("auth store is not valid UTF-8") from exc
    try:
        raw = json.loads(
            text,
            object_pairs_hook=JSONObject,
            parse_constant=reject_json_constant(
                lambda _value: AuthSchemaError("auth store contains an invalid JSON constant")
            ),
        )
    except AuthSchemaError:
        raise
    except json.JSONDecodeError as exc:
        raise AuthSchemaError("auth store contains invalid JSON") from exc
    return _validate_raw_document(raw)


def serialize_document(document: AuthDocument) -> bytes:
    """Serialize a validated document without changing its schema."""
    raw = {"version": AUTH_VERSION, "providers": document.as_mapping()}
    return (
        json.dumps(raw, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
        + b"\n"
    )


def _open_flags(*names: str, error_msg: str) -> int:
    flags = os.O_RDONLY
    for name in names:
        value = getattr(os, name, None)
        if value is None:
            raise AuthStoreError(error_msg)
        flags |= value
    return flags


def _validate_directory_stat(value: os.stat_result) -> None:
    if not stat.S_ISDIR(value.st_mode):
        raise AuthStoreError("auth store directory is not a directory")
    if value.st_uid != os.geteuid():
        raise AuthStoreError("auth store directory owner is invalid")
    if stat.S_IMODE(value.st_mode) != AUTH_DIRECTORY_MODE:
        raise AuthStoreError("auth store directory permissions are invalid")


def validate_file_stat(value: os.stat_result) -> None:
    if not stat.S_ISREG(value.st_mode):
        raise AuthStoreError("auth store file is not a regular file")
    if value.st_uid != os.geteuid():
        raise AuthStoreError("auth store file owner is invalid")
    if stat.S_IMODE(value.st_mode) != AUTH_FILE_MODE:
        raise AuthStoreError("auth store file permissions are invalid")
    if value.st_nlink != 1:
        raise AuthStoreError("auth store file has an invalid link count")


def _open_child_directory(parent_fd: int, name: str, flags: int, *, create: bool) -> int | None:
    if create:
        try:
            os.mkdir(name, AUTH_DIRECTORY_MODE, dir_fd=parent_fd)
        except FileExistsError:
            pass
        except OSError as exc:
            raise AuthStoreError("could not create the auth store directory") from exc
    try:
        return os.open(name, flags, dir_fd=parent_fd)
    except FileNotFoundError:
        if not create:
            return None
        raise AuthStoreError("could not open the auth store directory") from None
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.ENOTDIR}:
            raise AuthStoreError(
                "auth store directory path must not contain a symlink or non-directory component"
            ) from exc
        raise AuthStoreError("could not open the auth store directory") from exc


def _verify_directory_links(links: list[tuple[int, str, int]]) -> None:
    for ancestor_fd, name, child_fd in links:
        current = os.stat(name, dir_fd=ancestor_fd, follow_symlinks=False)
        opened_stat = os.fstat(child_fd)
        if (
            not stat.S_ISDIR(current.st_mode)
            or current.st_dev != opened_stat.st_dev
            or current.st_ino != opened_stat.st_ino
        ):
            raise AuthStoreError("auth store directory path changed during validation")


def open_directory(path: Path, *, create: bool) -> int | None:
    """Open ``path`` without resolving or releasing an intermediate component."""
    target = Path(path)
    if not target.is_absolute():
        target = Path.cwd() / target
    names = target.parts[1:]
    if any(name in {".", ".."} for name in names):
        raise AuthStoreError("auth store directory path contains traversal")

    flags = _open_flags(
        "O_DIRECTORY", "O_CLOEXEC", "O_NOFOLLOW", error_msg="secure directory flags are unavailable"
    )
    opened: list[int] = []
    links: list[tuple[int, str, int]] = []
    try:
        parent_fd = os.open(target.anchor, flags)
        opened.append(parent_fd)
        for name in names:
            child_fd = _open_child_directory(parent_fd, name, flags, create=create)
            if child_fd is None:
                return None
            opened.append(child_fd)
            links.append((parent_fd, name, child_fd))
            parent_fd = child_fd

        _validate_directory_stat(os.fstat(parent_fd))
        _verify_directory_links(links)
        opened.pop()
        return parent_fd
    except AuthError:
        raise
    except OSError as exc:
        raise AuthStoreError("could not open the auth store directory") from exc
    finally:
        for fd in reversed(opened):
            os.close(fd)


def verify_directory_path(path: Path, expected_fd: int) -> None:
    """Require a fresh traversal of ``path`` to reach ``expected_fd``'s inode."""
    current_fd = open_directory(path, create=False)
    if current_fd is None:
        raise AuthStoreError("auth store directory path changed during validation")
    try:
        expected = os.fstat(expected_fd)
        current = os.fstat(current_fd)
        if expected.st_dev != current.st_dev or expected.st_ino != current.st_ino:
            raise AuthStoreError("auth store directory path changed during validation")
    finally:
        os.close(current_fd)


def open_secure_file(dir_fd: int, name: str) -> int:
    flags = _open_flags("O_CLOEXEC", "O_NOFOLLOW", error_msg="secure file flags are unavailable")
    try:
        fd = os.open(name, flags, dir_fd=dir_fd)
    except FileNotFoundError:
        raise
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise AuthStoreError("auth store file must not be a symlink") from exc
        raise AuthStoreError("could not open the auth store file") from exc
    valid = False
    try:
        validate_file_stat(os.fstat(fd))
        valid = True
    finally:
        if not valid:
            os.close(fd)
    return fd


@contextmanager
def _exclusive_lock(directory_fd: int) -> Iterator[None]:
    try:
        fcntl.flock(directory_fd, fcntl.LOCK_EX)
    except OSError as exc:
        raise AuthStoreError("could not lock the auth store") from exc
    try:
        yield
    finally:
        primary = sys.exception()
        try:
            fcntl.flock(directory_fd, fcntl.LOCK_UN)
        except OSError as exc:
            if primary is not None:
                primary.add_note(f"auth store lock release failed: {exc}")
            else:
                raise AuthStoreError("could not unlock the auth store") from exc


def _read_fd(fd: int) -> bytes:
    chunks: list[bytes] = []
    while True:
        try:
            chunk = os.read(fd, 1024 * 1024)
        except OSError as exc:
            raise AuthStoreError("could not read the auth store file") from exc
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)


def _read_document_if_present(dir_fd: int, name: str) -> AuthDocument:
    try:
        fd = open_secure_file(dir_fd, name)
    except FileNotFoundError:
        return AuthDocument.empty()
    try:
        return parse_document(_read_fd(fd))
    finally:
        os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        try:
            written = os.write(fd, view)
        except OSError as exc:
            raise AuthStoreError("could not write the auth store file") from exc
        if written <= 0:
            raise AuthStoreError("could not write the auth store file")
        view = view[written:]


def _new_temp_file(dir_fd: int, temp_prefix: str) -> tuple[int, str]:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC | os.O_NOFOLLOW
    for _ in range(10):
        name = f"{temp_prefix}{secrets.token_hex(16)}"
        try:
            return os.open(name, flags, AUTH_FILE_MODE, dir_fd=dir_fd), name
        except FileExistsError:
            continue
        except OSError as exc:
            raise AuthStoreError("could not create the auth store temporary file") from exc
    raise AuthStoreError("could not create the auth store temporary file")


def _atomic_write(dir_fd: int, name: str, document: AuthDocument) -> None:
    write_secure_bytes(dir_fd, name, serialize_document(document))


def write_secure_bytes(
    dir_fd: int, name: str, data: bytes, *, temp_prefix: str = _TEMP_NAME_PREFIX
) -> None:
    """Replace credential bytes within an already validated, locked directory fd."""
    temp_name: str | None = None
    try:
        fd, temp_name = _new_temp_file(dir_fd, temp_prefix)
        try:
            os.fchmod(fd, AUTH_FILE_MODE)
            validate_file_stat(os.fstat(fd))
            write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)

        os.replace(temp_name, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        temp_name = None
        os.close(open_secure_file(dir_fd, name))
        os.fsync(dir_fd)
    except AuthError:
        raise
    except OSError as exc:
        raise AuthStoreError("could not atomically update the auth store") from exc
    finally:
        if temp_name is not None:
            try:
                os.unlink(temp_name, dir_fd=dir_fd)
            except OSError:
                pass


def inspect_metadata(path: Path | None = None) -> StoreMetadata:
    """Inspect fixed-path metadata without reading a credential value."""
    target = auth_store_path() if path is None else Path(path)
    try:
        directory_fd = open_directory(target.parent, create=False)
    except AuthError as exc:
        return StoreMetadata(path=target, directory_exists=True, issue=str(exc))
    if directory_fd is None:
        return StoreMetadata(path=target)

    directory_stat = os.fstat(directory_fd)
    base: dict[str, Any] = {
        "path": target,
        "directory_exists": True,
        "directory_secure": True,
        "directory_uid": directory_stat.st_uid,
        "directory_mode": stat.S_IMODE(directory_stat.st_mode),
    }
    try:
        try:
            file_fd = open_secure_file(directory_fd, target.name)
        except FileNotFoundError:
            return StoreMetadata(**base)
        except AuthError as exc:
            try:
                st = os.stat(target.name, dir_fd=directory_fd, follow_symlinks=False)
            except OSError:
                return StoreMetadata(**base, issue=str(exc))
            return StoreMetadata(
                **base,
                file_exists=True,
                file_uid=st.st_uid,
                file_mode=stat.S_IMODE(st.st_mode),
                file_nlink=st.st_nlink,
                issue=str(exc),
            )
        try:
            st = os.fstat(file_fd)
            return StoreMetadata(
                **base,
                file_exists=True,
                file_secure=True,
                file_uid=st.st_uid,
                file_mode=stat.S_IMODE(st.st_mode),
                file_nlink=st.st_nlink,
            )
        finally:
            os.close(file_fd)
    finally:
        os.close(directory_fd)


class AuthStore:
    """Read and atomically update the fixed Cambium auth store."""

    def __init__(self, path: Path | None = None) -> None:
        self._path = auth_store_path() if path is None else Path(path)

    @property
    def path(self) -> Path:
        return self._path

    @contextmanager
    def _locked_directory(self, *, create: bool) -> Iterator[int | None]:
        directory_fd = open_directory(self._path.parent, create=create)
        if directory_fd is None:
            if create:
                raise AuthStoreError("auth store directory is unavailable")
            yield None
            return
        try:
            with _exclusive_lock(directory_fd):
                yield directory_fd
        finally:
            os.close(directory_fd)

    def read(self) -> AuthDocument:
        directory_fd = open_directory(self._path.parent, create=False)
        if directory_fd is None:
            return AuthDocument.empty()
        try:
            return _read_document_if_present(directory_fd, self._path.name)
        finally:
            os.close(directory_fd)

    def save(self, document: AuthDocument) -> None:
        if not isinstance(document, AuthDocument):
            raise AuthSchemaError("auth store document is invalid")
        with self._locked_directory(create=True) as directory_fd:
            assert directory_fd is not None
            verify_directory_path(self._path.parent, directory_fd)
            _atomic_write(directory_fd, self._path.name, document)

    def set_provider(self, provider: str, api_key: str) -> None:
        provider = validate_provider_id(provider)
        _validate_api_key(provider, api_key)
        with self._locked_directory(create=True) as directory_fd:
            assert directory_fd is not None
            values = _read_document_if_present(directory_fd, self._path.name).as_mapping()
            values[provider] = {"api_key": api_key}
            self.save_document_in_locked_directory(directory_fd, values)

    def remove_provider(self, provider: str) -> bool:
        provider = validate_provider_id(provider)
        with self._locked_directory(create=False) as directory_fd:
            if directory_fd is None:
                return False
            values = _read_document_if_present(directory_fd, self._path.name).as_mapping()
            if provider not in values:
                return False
            del values[provider]
            self.save_document_in_locked_directory(directory_fd, values)
            return True

    def save_document_in_locked_directory(
        self, directory_fd: int, values: Mapping[str, Mapping[str, str]]
    ) -> None:
        """Serialize ``values`` while the caller owns the directory lock."""
        document = _validate_raw_document({"version": AUTH_VERSION, "providers": dict(values)})
        verify_directory_path(self._path.parent, directory_fd)
        _atomic_write(directory_fd, self._path.name, document)

    def launch_environment(self, base: Mapping[str, str] | None = None) -> dict[str, str]:
        """Build a scrubbed environment containing only stored provider keys."""
        return build_launch_environment(self.read(), base)

    def listed_entries(self) -> tuple[tuple[str, str], ...]:
        """Return provider names and derived names, never credential values."""
        return tuple((c.provider, derived_env_name(c.provider)) for c in self.read().providers)

    def has_provider(self, provider: str) -> bool:
        """Return whether ``provider`` is configured in the auth store.

        Reuses the validated store read and never returns or logs a key value.
        """
        return validate_provider_id(provider) in self.read().provider_names()


def build_launch_environment(
    document: AuthDocument | Mapping[str, str],
    base: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return a credential-scrubbed environment for an authorized profile."""
    if isinstance(document, Mapping):
        credentials = tuple(
            ProviderCredential(provider, api_key) for provider, api_key in sorted(document.items())
        )
        document = AuthDocument(AUTH_VERSION, credentials)
    elif not isinstance(document, AuthDocument):
        raise AuthSchemaError("auth store document is invalid")

    environment = scrub_environment(base)
    for credential in document.providers:
        environment[derived_env_name(credential.provider)] = credential.api_key
    return environment


def scrub_environment(base: Mapping[str, str] | None = None) -> dict[str, str]:
    """Remove credential-like variables from a subprocess environment.

    ``GIT_CONFIG_*`` variables are always preserved so paired
    ``GIT_CONFIG_KEY_0`` / ``GIT_CONFIG_COUNT`` entries stay intact.
    """
    source = os.environ if base is None else base
    return {
        name: value
        for name, value in source.items()
        if name.startswith("GIT_CONFIG_")
        or (
            not name.startswith(("CAMBIUM_PROVIDER_", "CAMBIUM_OAUTH_"))
            and not is_credential_like_name(name)
        )
    }


def read_stdin_key(stream: TextIO | None = None) -> str:
    """Read one key from stdin, removing only the conventional line ending."""
    source: Any = sys.stdin if stream is None else stream
    raw = getattr(source, "buffer", source).read(MAX_API_KEY_BYTES + 3)
    if isinstance(raw, str):
        try:
            raw = raw.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise AuthSchemaError("stdin key is not valid UTF-8") from exc
    if not isinstance(raw, bytes):
        raise AuthSchemaError("stdin key could not be read")
    if len(raw) > MAX_API_KEY_BYTES + 2:
        raise AuthSchemaError("stdin key is too long")
    if raw.endswith(b"\r\n"):
        raw = raw[:-2]
    elif raw.endswith(b"\n"):
        raw = raw[:-1]
    try:
        value = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise AuthSchemaError("stdin key is not valid UTF-8") from exc
    return _validate_api_key("stdin", value)


__all__ = [
    "AUTH_FILE_NAME",
    "AUTH_VERSION",
    "AUTH_DIRECTORY_MODE",
    "AUTH_FILE_MODE",
    "MIN_API_KEY_BYTES",
    "MAX_API_KEY_BYTES",
    "PROVIDER_ID_PATTERN",
    "AuthDocument",
    "AuthError",
    "AuthSchemaError",
    "AuthStore",
    "AuthStoreError",
    "AuthStoreMissing",
    "JSONObject",
    "ProviderCredential",
    "StoreMetadata",
    "auth_store_path",
    "build_launch_environment",
    "derived_env_name",
    "effective_home",
    "inspect_metadata",
    "open_directory",
    "open_secure_file",
    "parse_document",
    "read_stdin_key",
    "serialize_document",
    "scrub_environment",
    "validate_derived_env_name",
    "validate_file_stat",
    "validate_provider_id",
    "verify_directory_path",
    "write_all",
    "write_secure_bytes",
]
