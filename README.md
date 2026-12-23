# relayd

Message bus for epic orchestrators, `/task` agents and merge-train: per-recipient
inbox queues in SQLite, one daemon (`relayd`), one CLI (`relay`). Contract — [SPEC.md](SPEC.md).

## Build

```sh
cargo build --release      # target/release/relayd, target/release/relay
cargo test --workspace
```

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
