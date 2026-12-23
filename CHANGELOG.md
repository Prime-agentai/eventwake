# Changelog

## 0.1.4 (2026-12-23)

Two more tracebacks, found by running argprobe 0.2.0 against the CLI (it reported nothing on `ls`/`tail`,
which is why the rest was probed by hand) and then trying paths it cannot reach.

- `tail --state /nonexistent/dir`, or `run` with a `state_dir` under a directory you cannot write to, was a
  `PermissionError` traceback (exit 1). It is now `cannot use DIR as the state directory: Permission denied`,
  exit 2.
- `run -c <a directory>` was an `IsADirectoryError` traceback; it now says the path is a directory. A config that
  is not UTF-8 text (a binary file, a UTF-16 export) printed Python's codec message; it now says it is not valid
  UTF-8. Any other unreadable config is `cannot read: <reason>`.
- Tests 204 -> 208 (`tests/test_state_shape.py`); all four fail on 0.1.3. The two state-directory tests need a
  non-root user and are skipped as root.

## 0.1.3 (2026-12-12)

- A `state.json` with the wrong shape is refused with one line (`damaged state file: ...`, exit 2). Found by
  running `status --state DIR` on hand-edited files: a `subscriptions` entry that was not an object crashed
  with `AttributeError`, a `pending` entry without `key` crashed with `KeyError` (and would have crashed `run`
  on start), and a non-integer `seq` only failed on the first accepted event. Nothing is rewritten or dropped:
  fix or delete the file named in the message.

## 0.1.2 (2026-12-09)

Command-line argument handling, found by probing every flag with awkward values.

- `tail -n 0` and `-n -2` (and the same on `run`) waited forever, because no event count satisfies them.
  `-n/--count` must now be at least 1.
- Out-of-range ports (`tail --listen-port 70000`, `dev-server --http 99999`, `--control-port -1`) were an
  `OverflowError` traceback from `bind()`. They are argument errors now; `--http 0` and `--control-port 0`
  still mean "any free port".
- `--timeout 0|-5|nan|inf` surfaced urllib's wording ("Operation now in progress", "Timeout value out of
  range", "Invalid value NaN"). It must be a finite number above 0, on every command.
- `dev-server --every 0|nan`, `--heartbeat-ms 0` and `--retention 0|-1` were accepted; they are rejected.
- `init -c <path in a missing directory>` was a `FileNotFoundError` traceback; it is a one-line error (exit 2).
- `status --state <mistyped directory>` printed "no subscriptions recorded" and exited 0, which reads as a
  clean result. An explicit `--state` that is not a directory is now an error; the default state directory
  is still allowed to be absent.
- Tests 140 -> 195 (`tests/test_arguments.py`, in-process, so `cli.py` is now covered directly). The
  count-below-one tests hang on 0.1.1 by design of the bug, so a failure count against the old source is
  not quoted here.
- The optional interop step (`EVENTWAKE_INTEROP=1`) clones `t128n/github-events-mcp`, which now returns HTTP 404.
  `check.sh` says so in one line instead of a git credential prompt, and the README no longer presents the
  interop run as repeatable. The CI interop job is `continue-on-error`, so it does not redden main.

## 0.1.1 (2026-11-27)

- Fixed: a server entry in someone else's `.mcp.json`, `~/.claude.json` or Codex `config.toml`
  with a non-list `args` crashed `eventwake ls`/`run` with a `TypeError` (or, for a string,
  was silently split into one argument per character). It is now skipped with a reason, like
  every other unusable entry, and the remaining servers still resolve.
- Fixed: `eventwake.toml` accepted `timeout`, `max_age` and `webhook.ttl` of zero or below,
  a negative `batch_window`, and `webhook.listen` ports outside 1-65535. They now fail at load
  with a one-line error naming the key. (`batch_window = 0` stays valid: no batching.)
- Tests: 56 -> 140. New `tests/test_discovery_config.py` covers config discovery precedence and
  shadowing, `${VAR}` expansion and unset-variable refusal, malformed foreign config files, URL
  labels, and 38 config validation failures.

## 0.1.0 (2026-11-22)

First release.

- Client for the MCP Events extension (SEP-3415) on protocol 2026-07-28: poll, push (stdio and
  Streamable HTTP SSE) and webhook delivery, with `Mcp-Name` / `Mcp-Param-*` headers.
- Durable per-subscription state: the cursor and accepted events are committed together,
  `eventId` dedupe, `maxAgeMs`-bounded replay, gap accounting.
- Webhook receiver: Standard Webhooks verification, verification handshake, gap/terminated
  envelopes, TTL refresh, `deliveryStatus`.
- Sinks: run any agent CLI per batch (`claude -p`, `codex exec`...), a Claude Code channel
  (`eventwake channel`), or JSON lines.
- Untrusted-payload framing for every prompt.
- `eventwake dev-server`: a strict Events server for tests and demos.
- Interop harness for t128n/github-events-mcp. Fixed a crash when closing a chunked SSE
  stream that it exposed.
