# relayd

A message bus for coding agents that work on one task board. Each agent has an inbox in SQLite;
one daemon (`relayd`) routes messages and one CLI (`relay`) talks to it.

It is built for a setup where an orchestrator hands out the cards of an epic to several agents and a
merge train lands their branches. The board itself lives in
[kanband](https://github.com/potatoespotato/kanband), which `relayd` needs to check cards and epics.

```
orchestrator ── relay CLI ─┐
agent ───────── relay CLI ─┼── HTTP over a Unix socket ──> relayd ──> SQLite (WAL)
merge train ─── relay CLI ─┘                                 │
                                                             └──> kanband (cards, epics, events)
```

## Why

Typing messages straight into another agent's terminal interrupts whatever it is doing, fails when a
dialog is open, and leaves no record of who waits for whom. With `relayd`:

- Messages wait in the recipient's inbox until it takes them. Five messages are one wake-up.
- An agent works on one message at a time; blocking questions come first.
- A question, assessment or report stays open until it is answered.
- Agents can write to the orchestrator and to each other.
- Shared resources (a branch, a test stand) have locks with a queue and a lease.
- `relay log` restores the history of an epic after a crash or a context reset.
- The user gets a desktop notification when a participant with unread messages goes missing (it died or
  forgot to `wait`) or a blocking question waits for too long.

It does not start or stop agents, and it works on one host for one user.

## Layout

| Path | What it is |
|---|---|
| `crates/relay-core` | addresses, API types, HTTP client |
| `crates/relayd` | the daemon: store, routing, locks, timers |
| `crates/relay` | the CLI |
| `SPEC.md` | the contract, in Russian |

## Install

Linux, a recent stable Rust (edition 2024) and `kanban` in `PATH`.

```sh
git clone https://github.com/potatoespotato/relayd.git
cd relayd
cargo build --release
ln -s "$PWD/target/release/relay" "$PWD/target/release/relayd" ~/.local/bin/
```

The links point into `target/release`: after `cargo clean`, build again.

## Run the daemon

```sh
relay who                  # any relay command starts relayd if it is not running
relayd                     # or by hand: socket $XDG_RUNTIME_DIR/relayd/relay.sock, db ~/.local/state/relayd/relay.db
relayd --help              # thresholds, paths, notification command
```

`relay` looks for `relayd` next to its own binary, then in `PATH`; the log is
`~/.local/state/relayd/relayd.log`. Only one daemon can use a database. `notify-send` needs the
user's session D-Bus: a daemon started from an agent's shell inherits it from there, a
`systemd --user` service always has it. Set `RELAY_SOCKET` for both to use another socket.

`relay join` and `relay channel open` find the board through `kanban boards --json`, so run them
from the project directory the first time. `<board>` in addresses is the daemon's numeric board id,
the board title or the kanban `board_id`; output always shows the number. `relay boards` lists them.

## Agent loop

```sh
relay channel open epic:<board>/<epic>            # orchestrator, once
relay join orch:<board>/<epic> --role orch

relay wait orch:<board>/<epic>                    # 1. under Bash(run_in_background: true), end the turn
                                                  # 2. it exits with "inbox: N new, top=<kind>"
relay next orch:<board>/<epic>                    # 3. one event
relay answer <id> --from orch:<board>/<epic> --body "…" --next   # 4. question, assessment, report
relay ack orch:<board>/<epic> <id> --next         #    notice, answer, decision, lock
                                                  #    repeat until "пусто"
relay wait orch:<board>/<epic>                    # 5. back to step 1
```

Exit codes: 0 ok, 1 error, 2 refused by the bus rules, 3 `wait` replaced by a newer `wait`.

## Example

An agent asks, the orchestrator answers. The board is `demo` with id 1, the epic is `docs`.

```sh
# agent
relay join agent:demo/docs-7 --role agent
relay send --from agent:1/docs-7 --channel epic:1/docs --kind question --blocking \
  --subject "Which format?" --body "JSON or YAML"
relay wait agent:1/docs-7          # in the background; exits when the answer arrives

# orchestrator
relay next orch:1/docs             # prints the question and its id, say 12
relay answer 12 --from orch:1/docs --body "JSON"

# agent, woken up
relay next agent:1/docs-7          # prints the answer, say 13
relay ack agent:1/docs-7 13
```

## Commands

| Command | What it does |
|---|---|
| `boards` | boards the daemon knows: id, title, `board_id`, folder |
| `channel open\|close` | open an epic's channel, close it at the end |
| `join`, `leave` | enter and leave the bus; the inbox stays |
| `wait` | block until the inbox has something |
| `next`, `ack`, `answer` | take one message and close it |
| `hold` | set a question aside until the user answers; `next` goes on |
| `send` | publish an assessment, question, report or notice; `--to` names one or more recipients |
| `cancel` | take back your own message |
| `decision` | publish the user's decision to the agents of the named cards, including those who join later |
| `lock acquire\|release\|renew\|status` | locks for shared resources; `board:<board>/<name>` is one lock under any name of the board |
| `who`, `feed`, `show`, `log` | participants, inboxes, one message, history |

`--json` works with every command. CLI messages and `--help` are in Russian.

## Tests

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## License

[MIT](LICENSE)
