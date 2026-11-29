"""Small CLI primitives shared without importing the command entry point."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from enum import IntEnum
from typing import NoReturn, TypeVar, cast, overload


class ExitCode(IntEnum):
    SUCCESS = 0
    FAILURE = 1
    USAGE = 2
    TEMPORARY_FAILURE = 75
    INTERRUPTED = 130


_NamespaceT = TypeVar("_NamespaceT")


class SafeArgumentParser(argparse.ArgumentParser):
    """Do not echo arbitrary rejected tokens, which may be credentials."""

    @overload
    def parse_known_args(
        self,
        args: Iterable[str] | None = None,
        namespace: None = None,
    ) -> tuple[argparse.Namespace, list[str]]: ...

    @overload
    def parse_known_args(
        self,
        args: Iterable[str] | None,
        namespace: _NamespaceT,
    ) -> tuple[_NamespaceT, list[str]]: ...

    @overload
    def parse_known_args(
        self,
        *,
        namespace: _NamespaceT,
    ) -> tuple[_NamespaceT, list[str]]: ...

    def parse_known_args(
        self,
        args: Iterable[str] | None = None,
        namespace: _NamespaceT | None = None,
    ) -> tuple[argparse.Namespace | _NamespaceT, list[str]]:
        if args is not None and "--" in args and self.prog.endswith(" run"):
            self.error("invalid command arguments")
        return cast(
            tuple[argparse.Namespace | _NamespaceT, list[str]],
            super().parse_known_args(args, namespace),
        )

    def error(self, message: str) -> NoReturn:
        if "unrecognized arguments" in message or "invalid choice" in message:
            message = "invalid command arguments"
        super().error(message)


_SafeArgumentParser = SafeArgumentParser
