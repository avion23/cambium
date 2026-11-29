# Operations runbook

Install, configure providers, preflight, canary, run, recover, roll back.
Exact flags: `cambium <command> --help`. Event meanings:
[event reference](../reference/events.md). Codex OAuth details:
[Codex activation](codex-activation.md).

## 1. Install

Development checkout:

```sh
uv sync --extra dev
./scripts/install_hooks.sh
uv run cambium --help
```

Production: install one immutable wheel built from a clean release checkout;
never run production from a source tree. Requires Python 3.12+.

```sh
python -m venv .venv && . .venv/bin/activate
python -m pip install --upgrade pip build
python -m build --wheel --outdir dist
python -m pip install --force-reinstall dist/<wheel-file>
cambium version
```

Record the wheel filename with the deployment so rollback can reinstall it.

## 2. Configure providers

`providers.json` holds routing metadata only, never secrets. Default path:
`$HOME/.config/cambium/providers.json`; override with `CAMBIUM_PROVIDERS`.
Accepted fields are validated by `provider_config.py`; `reasoning_effort` is
accepted only with `codex_responses` or `chat_completions`.

```json
{
  "providers": [
    {
      "name": "codex",
      "tier": "reasoning",
      "model": "gpt-5.6-luna",
      "auth": "codex_chatgpt",
      "protocol": "codex_responses",
      "reasoning_effort": "max",
      "supports_native_tools": true,
      "enabled": true,
      "required": true,
      "priority": 0
    },
    {
      "name": "zai",
      "tier": "fast",
      "auth": "api_key",
      "protocol": "chat_completions",
      "base_url": "https://api.z.ai/api/coding/paas/v4",
      "api_key_env": "CAMBIUM_PROVIDER_ZAI_API_KEY",
      "model": "glm-5.3",
      "reasoning_effort": "low",
      "supports_native_tools": true,
      "rpm": 60,
      "timeout_s": 90.0,
      "enabled": true,
      "required": false,
      "priority": 2
    }
  ]
}
```

```sh
export CAMBIUM_PROVIDERS="$HOME/.config/cambium/providers.json"
chmod 600 "$CAMBIUM_PROVIDERS"
```

Rules:

- A `codex_chatgpt` entry takes no `base_url`, `api_key_env`, or token; the
  trusted profile pins endpoint and OAuth flow.
- Every enabled provider is eligible for call-time fallback. A single-entry file
  is the explicit no-fallback policy. Add a fallback as its own entry and canary
  it separately.

## 3. Credentials

```sh
cambium auth set zai --stdin            # API key from stdin, never argv
cambium auth list                        # configured providers and derived names
cambium auth oauth import-codex-cli      # reuse an existing Codex CLI login
cambium auth oauth login codex           # or device flow
cambium auth oauth status codex
```

Run these as the OS account that runs Cambium. Never print, copy, or commit the
auth or OAuth stores. Workers receive only authorized credential material;
refresh tokens stay in the supervisor.

## 4. Preflight

```sh
cambium doctor
cambium doctor --oauth-live     # real refresh-token exchange; may consume quota; no model call
```

Launch requires zero `FAIL` results. Rerun both after any credential or
provider-file change.

## 5. Disposable canary

The first model call never targets a production checkout.

```sh
CANARY_ROOT="$(mktemp -d)"
mkdir -p "$CANARY_ROOT/repo"
git -C "$CANARY_ROOT/repo" init
git -C "$CANARY_ROOT/repo" config user.name "Cambium canary"
git -C "$CANARY_ROOT/repo" config user.email "cambium-canary@invalid"
printf '%s\n' '# Cambium canary' > "$CANARY_ROOT/repo/README.md"
git -C "$CANARY_ROOT/repo" add README.md
git -C "$CANARY_ROOT/repo" commit -m "Seed canary"

cambium run \
  --repo "$CANARY_ROOT/repo" \
  --session-dir "$CANARY_ROOT/session" \
  --provider codex:gpt-5.6-luna \
  --max-wall-s 120 --max-tokens 4000 --max-turns 6 --max-workers 1 \
  --json \
  "Read README.md and report its title. Do not modify files."
```

Stop on a non-zero exit or any change to the canary checkout. Inspect durable
artifacts, not stdout:

```sh
S="$CANARY_ROOT/session"
python -m json.tool "$S/.cambium/result.json"
cambium session show "$S"
cambium session status "$S"
cambium session usage "$S"
cambium monitor "$S" --once --json
cambium doctor --session-dir "$S"
```

`.cambium/result.json` is the canonical root result. Check `status`,
`exit_code`, `session_id`, `provider`, `fell_back_from`, and `event_log_ref`
(a `sqlite:` reference to that session's `.cambium/events.db`). Confirm
`task_assigned`, `usage_event`, `result`, and `session_ended` events exist.

## 6. Run

| Workflow | Command |
| --- | --- |
| One prompt | `cambium run --repo . --json PROMPT` |
| Interactive | `cambium tui --repo .` (`--continue [SESSION]` to reconnect) |
| Static plan | `cambium supervisor --session-dir DIR --plan plan.json` |
| Live view | `cambium monitor SESSION` (`--once --json` for a snapshot) |
| Quota | `cambium quota status` (read-only); `cambium quota observe` (writes) |

Unpinned runs use every enabled provider with usable credentials. `run` and
`tui` accept `--model MODEL`, `--model PROVIDER/MODEL`,
`--provider PROVIDER[:MODEL]`, and `--reasoning-effort EFFORT`. An explicit
empty provider allowlist denies all providers.

Minimal static plan; flat entries are independent roots, not children:

```json
{
  "tasks": [
    {
      "task_id": "api",
      "task": "Implement the API change",
      "repo": "/work/repo",
      "worktree_path": "/work/session/api",
      "branch": "cambium/api"
    }
  ]
}
```

## 7. Exit codes and recovery

| Outcome | Root status | Exit | Recovery |
| --- | --- | --- | --- |
| Success | `succeeded` | 0 | None |
| Turn / token / wall budget reached | `suspended` | 5 | `cambium session resume SESSION` |
| CAST fold paused (`compaction_paused`) | `suspended` | 5 | `cambium session resume SESSION` |
| Hard wall deadline `H = D + 120 s` exceeded | `failed` (timeout) | 3 | Not resumable; rerun |

Budget defaults: 2,000 turns, 10,000,000 tokens, 18,000 wall seconds.
`task_suspended` carries the checkpoint reference and the exact resume command.
Resume requires `plan.json` in the session directory; completed tasks whose
merge was reconciled are skipped. Resume is never automatic, and a changed
worktree or disabled `context_reuse` fails closed.

Salvage: a dirty or inconsistent worktree is captured as a bounded artifact
(`worktree_salvaged`) before recovery or cleanup; the root result carries
`salvage_ref` and a diff capped at 1,000,000 bytes. A failed cleanup is
retained (`worktree_cleanup_deferred`), not forced.

Publication: a worker makes at most one fenced commit per generation; the
supervisor validates it against the actual worktree before advancing the ref.
A read-only success keeps `HEAD == base`.

## 8. Monitor

Alert on: `doctor` `FAIL`, non-zero session exit, missing `events.db`,
`provider_boundary_degraded`, `worker_failed`, `merge_failed`,
`compaction_paused`, `task_suspended`, and an unexpected non-null
`fell_back_from`. Keep session directories for incident review.

## 9. Roll back

1. Stop new admissions in the process manager; let active sessions finish or
   cancel them.
2. Preserve affected session directories and their `.cambium/` artifacts.
3. `python -m pip install --force-reinstall <known-good-wheel-file>`.
4. Restore the last approved `providers.json` from the deployment store, not
   from Git or shell history.
5. Run `cambium doctor`, `cambium doctor --oauth-live`, and the canary before
   admitting work.

Never roll back OAuth by copying token files; re-run
`cambium auth oauth import-codex-cli` or the device flow.
