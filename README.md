# bilibili-steward (`bili-ops`)

Local-first Bilibili longform publishing queue, CLI, and pluggable Matrix HTTP steward for **One Person Lab**.

Designed as a zero-dependency Python 3.11+ stdlib companion to `biliup-cli`, symmetrical with `rednote-steward` (`xhs-ops`):

- **Zero AI Tokens for Mechanical Ops**: Scheduled uploads, rolling-24h anti-throttle guards, post-release pinned reference comments, and creator analytics snapshots run deterministically in a lightweight daemon.
- **Dual Providers (Contract C)**:
  - `--provider local-queue`: Fully standalone local JSON queue (zero hub dependency).
  - `--provider matrix-http`: Connects to any OPL Content Matrix v3 HTTP hub (`target_platform=bilibili`, `channel_id=bilibili-longform`), streams artifacts via HTTP Range with SHA-256 verification, and persists acks/metadata through a local SQLite WAL transactional outbox.
- **Built-in Safety Guards**:
  - Rolling 24-hour API submission cap (default `<= 8`, prevents cross-midnight Bilibili `21566` throttling).
  - Minimum interval between uploads (default `>= 25 min`) and allowed CST hours window (default `9-22`).
  - Rolling 15-day `--dtime` slot finder (`[now+4h+15m, now+15d-15m]`), `<= 1` public release per calendar day.
  - 4-pillar round-robin selector with `bilibili_native` priority within each pillar.
  - Idempotent pinned comments: persists `rpid` immediately after `comment add` and reuses it on `comment top` retries so comments are never duplicated.

## Quick Start

```bash
python3 -m pip install -e .

# Standalone local queue status
bili-ops status --provider local-queue --queue ./queue.json --cookie-file ./cookies.json

# Connected to Content Matrix HTTP hub (single account)
bili-ops status --provider matrix-http --account <account_id> --cookie-file ./cookies.json
bili-ops plan   --provider matrix-http --account <account_id>
bili-ops daemon --provider matrix-http --account <account_id> --worker-node pub-bili --cookie-file ./cookies.json

# Multi-account unified supervisor (discovers platforms.bilibili; keeps enabled=false accounts in standby)
bili-ops status --accounts auto --accounts-root /path/to/accounts
bili-ops daemon --accounts auto --accounts-root /path/to/accounts --worker-node pub-bili
```

## Environment Variables

- `OPL_STATE_API_URL`: Matrix HTTP hub base URL (falls back to `~/.config/opl/matrix-state-api.url`).
- `OPL_STATE_BEARER_TOKEN`: Bearer token (falls back to `OPL_STATE_TOKEN_FILE` or `~/.config/opl/matrix-state-api.token`).
- `BILI_OPS_STATE_DIR`: Local outbox/metrics directory (defaults to `~/.local/share/bilibili-steward`).

## License

MIT
