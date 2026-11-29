"""Terminal UI and live monitoring frontends for Cambium (core -> events -> ui).

Headless core modules never import from ``cambium.ui``; frontends consume
durable events, snapshots, and core entrypoints strictly downward.
"""

from __future__ import annotations

__all__: list[str] = []
