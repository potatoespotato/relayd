//! Бинарник `relayd` как процесс: сокет, остановка, падение, цикл проверок по времени.

mod common;

use std::path::Path;
use std::process::{Child, Command, Stdio};

use common::{BOARD_ID, Kanband, TITLE, notices, until};
use relay_core::api::{
    AddrRequest, BoardRef, ChannelRequest, Done, JoinRequest, Joined, Kind, Next, Published,
    SendRequest,
};
use relay_core::client::{Client, ClientError};

fn relayd(dir: &Path, extra: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_relayd"));
    cmd.arg("--socket")
        .arg(dir.join("run/relay.sock"))
        .arg("--db")
        .arg(dir.join("state/relay.db"))
        .arg("--notify-command")
        .arg(dir.join("notify"))
        .args(extra)
        .stderr(Stdio::null());
    cmd
}

fn start(dir: &Path, extra: &[&str]) -> (Child, Client) {
    let child = relayd(dir, extra).spawn().unwrap();
    let client = Client::new(dir.join("run/relay.sock"));
    until("relayd отвечает", || client.is_up());
    (child, client)
}

fn open_epic(client: &Client, kanband: &Kanband) {
    let board = Some(BoardRef {
        board_id: BOARD_ID.into(),
        title: Some(TITLE.into()),
        folder: kanband.config.parent().unwrap().into(),
        config: kanband.config.clone(),
        socket: kanband.socket.clone(),
    });
    let _: Done = client
        .call(
            "/channel",
            &ChannelRequest {
                channel: "epic:b/X".into(),
                open: true,
                board: board.clone(),
            },
        )
        .unwrap();
    for (addr, role) in [("orch:b/X", "orch"), ("agent:b/c-1", "agent")] {
        let _: Joined = client
            .call(
                "/join",
                &JoinRequest {
                    addr: addr.into(),
                    role: role.into(),
                    channels: vec![],
                    card: None,
                    session: None,
                    board: board.clone(),
                },
            )
            .unwrap();
    }
}

fn report(client: &Client) -> i64 {
    let sent: Published = client
        .call(
            "/send",
            &SendRequest {
                from: "agent:1/c-1".into(),
                channel: "epic:1/X".into(),
                to: Vec::new(),
                kind: Kind::Report,
                subject: "готово".into(),
                body: String::new(),
                reference: None,
                ref_hash: None,
                card: Some("c-1".into()),
                reply_to: None,
                blocking: false,
            },
        )
        .unwrap();
    assert_eq!(sent.recipients, ["orch:1/X"]);
    sent.id
}

fn next(client: &Client, addr: &str) -> Result<Next, ClientError> {
    client.call("/next", &AddrRequest { addr: addr.into() })
}

fn signal(child: &Child, name: &str) {
    let status = Command::new("kill")
        .args([name, &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn sigterm_exits_cleanly_and_second_instance_yields() {
    let dir = tempfile::tempdir().unwrap();
    let (mut child, client) = start(dir.path(), &[]);
    let second = relayd(dir.path(), &[]).status().unwrap();
    assert_eq!(second.code(), Some(0));
    assert!(client.is_up(), "второй экземпляр не занял сокет первого");
    signal(&child, "-TERM");
    assert_eq!(child.wait().unwrap().code(), Some(0));
    assert!(!client.socket().exists());
}

#[test]
fn database_has_one_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let (mut child, client) = start(dir.path(), &[]);
    // Другой сокет, та же база: два демона не видели бы ожиданий друг друга.
    let other = Command::new(env!("CARGO_BIN_EXE_relayd"))
        .arg("--socket")
        .arg(dir.path().join("other.sock"))
        .arg("--db")
        .arg(dir.path().join("state/relay.db"))
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(other.code(), Some(1));
    assert!(!dir.path().join("other.sock").exists());
    assert!(client.is_up());
    signal(&child, "-TERM");
    child.wait().unwrap();
}

#[test]
fn queue_and_open_item_survive_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let kanband = Kanband::start(dir.path(), &[("c-1", Some("X"))]);
    let (mut child, client) = start(dir.path(), &[]);
    open_epic(&client, &kanband);
    let (first, second) = (report(&client), report(&client));
    let taken = next(&client, "orch:1/X").unwrap();
    assert_eq!(taken.item.unwrap().event.id, first);
    signal(&child, "-KILL");
    child.wait().unwrap();

    let (mut child, client) = start(dir.path(), &[]);
    let Err(ClientError::Api(refused)) = next(&client, "orch:1/X") else {
        panic!("открытый элемент должен дать отказ");
    };
    assert_eq!(refused.open, Some(first));
    let shown: relay_core::api::EventView = client
        .call("/show", &relay_core::api::IdRequest { id: second })
        .unwrap();
    assert_eq!(shown.deliveries[0].state.as_str(), "new");
    signal(&child, "-TERM");
    child.wait().unwrap();
}

#[test]
fn sweeper_runs_in_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let kanband = Kanband::start(dir.path(), &[("c-1", Some("X"))]);
    let extra = ["--absent-after", "50ms", "--sweep-every", "10ms"];
    let (mut child, client) = start(dir.path(), &extra);
    open_epic(&client, &kanband);
    report(&client);
    until(
        "уведомление об оркестраторе",
        || !notices(dir.path()).is_empty(),
    );
    let lines = notices(dir.path());
    assert_eq!(lines.len(), 1);
    assert!(
        lines[0].starts_with("orch:1/X отсутствует | входящих: 1, из них blocking: 0"),
        "{lines:?}"
    );
    signal(&child, "-TERM");
    child.wait().unwrap();
}

#[test]
fn hung_notification_stops_neither_the_sweeper_nor_the_exit() {
    let dir = tempfile::tempdir().unwrap();
    let kanband = Kanband::start(dir.path(), &[("c-1", Some("X"))]);
    let hung = dir.path().join("hung");
    std::fs::write(
        &hung,
        "#!/bin/sh\necho \"$1\" >> \"$0.log\"\nexec sleep 30\n",
    )
    .unwrap();
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(&hung, mode).unwrap();
    let hung = hung.to_str().unwrap();
    let extra = ["--absent-after", "50ms", "--sweep-every", "10ms"];
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_relayd"));
    cmd.arg("--socket")
        .arg(dir.path().join("run/relay.sock"))
        .arg("--db")
        .arg(dir.path().join("state/relay.db"))
        .args(["--notify-command", hung])
        .args(extra)
        .stderr(Stdio::null());
    let mut child = cmd.spawn().unwrap();
    let client = Client::new(dir.path().join("run/relay.sock"));
    until("relayd отвечает", || client.is_up());
    open_epic(&client, &kanband);
    report(&client);
    let shown = || std::fs::read_to_string(format!("{hung}.log")).unwrap_or_default();
    until(
        "первое уведомление запущено",
        || shown().lines().count() == 1,
    );
    // Возврат и новое отсутствие: второе уведомление возможно, только если проходы идут.
    next(&client, "orch:1/X").unwrap();
    report(&client);
    until(
        "второе уведомление при зависшем первом",
        || shown().lines().count() == 2,
    );
    let asked = std::time::Instant::now();
    signal(&child, "-TERM");
    assert_eq!(child.wait().unwrap().code(), Some(0));
    assert!(asked.elapsed() < std::time::Duration::from_secs(5));
}
