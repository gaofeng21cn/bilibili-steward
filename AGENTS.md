# AGENTS.md — `bilibili-steward`

- **Scope**: Zero-dependency Python 3.11+ stdlib publishing steward (`bili-ops`) wrapping `biliup-cli` for headless Bilibili longform scheduling, pinned source comments, metrics snapshots, and read-only comment collection.
- **Zero Secrets**: Never commit cookies, bearer tokens, private account IDs, UIDs, LAN IPs, SQLite DBs, or logs.
- **Provider Isolation**: Contract C supports `--provider local-queue` (standalone JSON queue, zero hub dependency) and `--provider matrix-http` (talks to an external Content Matrix state hub over HTTP + Range artifact downloads + SQLite WAL outbox).
- **Rate Guard Defaults**: Rolling 24h submission cap `<= 8`, minimum interval `>= 25 min`, `<= 1` public release per calendar day, `--dtime` strictly within `[now+4h+15m, now+15d-15m]`, idempotent `pinned_rpid` reuse (never repost comments on pin retry).
- **Verify**: `python3 -m unittest discover -s tests -v`.
