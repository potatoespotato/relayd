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
relayd                     # socket $XDG_RUNTIME_DIR/relayd/relay.sock, db ~/.local/state/relayd/relay.db
relayd --help              # thresholds, paths, notification command
```

The daemon needs the user's session D-Bus for `notify-send`; run it as a `systemd --user`
service. `relay` does not start it. Set `RELAY_SOCKET` for both to use another socket.

`relay join` and `relay channel open` find the board through `kanban boards --json`, so run them
from the project directory. `<board>` in addresses is the board title or `board_id`; the first
name used for a board is the only one accepted afterwards.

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
