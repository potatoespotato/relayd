//! Крайние случаи: гонки, отказы, замена ожиданий, правила без отдельного критерия.

use crate::common::{A1, A2, MIN, ORCH, TITLE, World, until};
use relay_core::api::{WaitRequest, Waited};
use relay_core::client::Client;
use serde_json::json;

const QA: &str = "repo:back/qa";

#[test]
fn event_published_while_wait_connects_is_not_missed() {
    let w = World::epic_x();
    for _ in 0..30 {
        let wait = w.background(&["wait", ORCH]);
        let id = w.send(A1, "notice", "n", &[]);
        assert_eq!(wait.finish(), (0, "inbox: 1 new, top=notice\n".into()));
        assert_eq!(w.next_id(ORCH), id);
        w.ok(&["ack", ORCH, &id.to_string()]);
    }
}

#[test]
fn concurrent_next_takes_one_item() {
    let w = World::epic_x();
    for i in 0..8 {
        w.send(A1, "report", &i.to_string(), &[]);
    }
    let all: Vec<_> = (0..8).map(|_| w.background(&["next", ORCH])).collect();
    let mut codes: Vec<i32> = all.into_iter().map(|b| b.finish().0).collect();
    codes.sort();
    assert_eq!(codes, [0, 2, 2, 2, 2, 2, 2, 2]);
    let taken = w.json(&["feed", "--addr", ORCH, "--state", "taken"]);
    assert_eq!(taken.as_array().unwrap().len(), 1);
}

#[test]
fn refused_answer_with_next_changes_nothing() {
    let w = World::epic_x();
    let first = w.send(A1, "report", "1", &[]);
    let second = w.send(A1, "report", "2", &[]);
    assert_eq!(w.next_id(ORCH), first);
    let long = "x".repeat(2049);
    let id = first.to_string();
    let (code, _) = w.fails(&["answer", &id, "--from", ORCH, "--body", &long, "--next"]);
    assert_eq!(code, 2);
    let expected = [(first, "taken".to_owned()), (second, "new".to_owned())];
    assert_eq!(w.queue(ORCH), expected);
    assert_eq!(w.queue(A1), []);
}

#[test]
fn item_must_be_taken_to_be_closed_and_only_by_its_recipient() {
    let w = World::epic_x();
    let id = w.send(A1, "report", "r", &[]).to_string();
    let answer = |from: &str| w.fails(&["answer", &id, "--from", from, "--body", "ок"]).0;
    assert_eq!(answer(ORCH), 2, "ещё new");
    assert_eq!(answer(A2), 1, "не получатель");
    let notice = w.send(ORCH, "notice", "n", &["--to", A1]);
    assert_eq!(w.next_id(A1), notice);
    let on_notice = ["answer", &notice.to_string(), "--from", A1, "--body", "ок"];
    assert_eq!(w.fails(&on_notice).0, 2, "notice закрывает ack");
}

#[test]
fn one_answer_closes_a_broadcast_for_everyone() {
    let w = World::epic_x();
    w.ok(&["channel", "open", "epic:b/Y"]);
    w.ok(&["join", "orch:b/Y", "--role", "orch"]);
    w.ok(&["join", "train:b/1", "--role", "train"]);
    let ask = |subject: &str| w.send("train:b/1", "question", subject, &["--channel", "board:b"]);
    let id = ask("кто держит qa?");
    assert_eq!(w.next_id(ORCH), id);
    assert_eq!(w.next_id("orch:b/Y"), id);
    let text = id.to_string();
    w.ok(&["answer", &text, "--from", "orch:b/Y", "--body", "я"]);
    assert_eq!(w.state(id, ORCH), "done");
    let late = w.fails(&["answer", &text, "--from", ORCH, "--body", "и я"]);
    assert_eq!(late.0, 2);
    let following = ask("а теперь?");
    assert_eq!(w.next_id(ORCH), following, "закрытое не держит очередь");
    assert_eq!(w.queue("train:b/1").len(), 1, "ответ один");
}

#[test]
fn cancel_frees_a_taken_item() {
    let w = World::epic_x();
    let id = w.send(A1, "question", "q", &["--blocking"]);
    assert_eq!(w.next_id(ORCH), id);
    let text = id.to_string();
    w.ok(&["cancel", &text]);
    assert_eq!(w.state(id, ORCH), "cancelled");
    let answer = w.fails(&["answer", &text, "--from", ORCH, "--body", "поздно"]);
    assert_eq!(answer.0, 2);
    assert_eq!(w.next(ORCH)["empty"], true);
    assert_eq!(w.fails(&["cancel", &text]).0, 2, "отзывать больше нечего");
    w.pass(MIN * 31);
    assert_eq!(w.notices(), [] as [&str; 0], "отозванное ответа не ждёт");
}

#[test]
fn second_wait_replaces_the_first() {
    let w = World::epic_x();
    let group = w.wait(&[A1, A2]);
    let single = w.background(&["wait", A2]);
    assert_eq!(group.finish(), (3, String::new()));
    until("ждёт только второй", || {
        !w.app().is_waiting(A1)
    });
    assert!(w.app().is_waiting(A2));

    // Опоздавшее переподключение старого процесса новый wait не вытесняет.
    let old: Waited = Client::new(w.path("relay.sock"))
        .call(
            "/wait",
            &WaitRequest {
                addrs: vec![A2.into()],
                started_us: 1,
            },
        )
        .unwrap();
    assert_eq!(old, Waited::Replaced);
    w.send(ORCH, "notice", "n", &["--to", A2]);
    assert_eq!(single.finish(), (0, "inbox: 1 new, top=notice\n".into()));
}

#[test]
fn group_wait_names_the_addresses() {
    let w = World::epic_x();
    let wait = w.wait(&[A1, A2]);
    w.send(ORCH, "notice", "n", &["--to", A2]);
    let line = format!("inbox: 1 new, top=notice ({A2})\n");
    assert_eq!(wait.finish(), (0, line));
}

#[test]
fn killed_wait_is_not_open_any_more() {
    let w = World::epic_x();
    let wait = w.wait(&[ORCH]);
    w.pass(MIN * 60);
    let who = w.json(&["who", "--channel", "epic:b/X"]);
    let orch = who.as_array().unwrap().iter().find(|p| p["addr"] == ORCH);
    assert_eq!(orch.unwrap()["waiting"], true);
    assert_eq!(orch.unwrap()["absent"], false, "wait открыт — на месте");
    wait.kill();
    until("обрыв замечен", || !w.app().is_waiting(ORCH));
    // Отсчёт T — от обрыва, а не от запуска wait.
    w.send(A1, "report", "r", &[]);
    w.pass(MIN * 29);
    assert_eq!(w.notices(), [] as [&str; 0]);
    w.pass(MIN * 2);
    assert_eq!(w.notices().len(), 1);
}

#[test]
fn wait_gives_up_when_the_daemon_stays_down() {
    let mut w = World::epic_x();
    w.set_env("RELAY_RECONNECT_FOR", "300ms");
    let wait = w.wait(&[ORCH]);
    w.stop_daemon(false);
    assert_eq!(wait.finish(), (1, String::new()));
    assert_eq!(
        w.spawned_daemons(),
        [] as [u32; 0],
        "wait сам демон не поднимает"
    );
}

#[test]
fn absence_notice_is_not_repeated_by_a_restarted_daemon() {
    let mut w = World::epic_x();
    w.send(A1, "report", "r", &[]);
    w.pass(MIN * 31);
    assert_eq!(w.notices().len(), 1);
    w.stop_daemon(true);
    w.start_daemon(MIN * 31);
    w.pass(MIN * 60);
    assert_eq!(w.notices().len(), 1);
}

#[test]
fn restart_does_not_make_waiting_participants_absent() {
    let mut w = World::epic_x();
    w.stop_daemon(true);
    // Демон не работал час: чем заняты участники, он не знает и даёт им T с запуска.
    w.start_daemon(MIN * 60);
    w.pass(MIN * 29);
    let who = w.json(&["who"]);
    let absent = |p: &serde_json::Value| p["absent"] == true;
    assert!(!who.as_array().unwrap().iter().any(absent), "{who}");
}

#[test]
fn lock_queue_without_wait_signals_through_the_inbox() {
    let w = World::epic_x();
    let first = w.ok(&["lock", "acquire", QA, "--holder", A1, "--lease", "5m"]);
    assert!(first.starts_with("выдана: "), "{first}");
    let queued = w.relay(&["lock", "acquire", QA, "--holder", A2, "--lease", "1h"]);
    assert_eq!(queued.status.code(), Some(2));
    let queued = String::from_utf8(queued.stdout).unwrap();
    assert!(queued.starts_with("НЕ выдана, в очереди 1-й"), "{queued}");
    w.app().clock.advance(MIN * 4);
    w.ok(&["lock", "renew", QA, "--holder", A1]);
    w.pass(MIN * 4);
    let status = w.json(&["lock", "status", QA]);
    assert_eq!(status["holder"], A1, "продлённый lease не истёк");
    assert_eq!(status["queue"], json!([A2]));

    w.ok(&["lock", "release", QA, "--holder", A1]);
    let granted = w.next(A2);
    assert_eq!(granted["kind"], "lock");
    assert_eq!(granted["subject"], format!("выдана: {QA}"));
    w.pass(MIN * 59);
    assert_eq!(
        w.json(&["lock", "status", QA])["holder"],
        A2,
        "свой --lease"
    );
    w.pass(MIN * 2);
    assert_eq!(w.json(&["lock", "status", QA])["holder"], json!(null));
    assert_eq!(w.fails(&["lock", "release", QA, "--holder", A2]).0, 2);
}

#[test]
fn leave_frees_locks_and_stops_delivery() {
    let w = World::epic_x();
    w.ok(&["lock", "acquire", QA, "--holder", A1]);
    let queued = w.relay(&["lock", "acquire", QA, "--holder", A2]);
    assert_eq!(queued.status.code(), Some(2));
    let kept = w.send(ORCH, "notice", "до ухода", &["--to", A1]);
    w.ok(&["leave", A1]);
    assert_eq!(w.json(&["lock", "status", QA])["holder"], A2);
    let args = [
        "send",
        "--from",
        A1,
        "--channel",
        "epic:b/X",
        "--kind",
        "notice",
        "--subject",
        "s",
    ];
    assert_eq!(w.fails(&args).0, 2);
    w.ok(&["join", A1, "--role", "agent"]);
    assert_eq!(w.next_id(A1), kept, "очередь пережила уход");
}

#[test]
fn question_without_a_recipient_is_refused() {
    let w = World::epic_x();
    w.ok(&["leave", ORCH]);
    let send = |kind| {
        w.relay(&[
            "send",
            "--from",
            A1,
            "--channel",
            "epic:b/X",
            "--kind",
            kind,
            "--subject",
            "s",
        ])
    };
    assert_eq!(send("question").status.code(), Some(2));
    let notice = send("notice");
    assert_eq!(notice.status.code(), Some(0));
    let out = String::from_utf8(notice.stdout).unwrap();
    assert!(out.contains("получателей нет"), "{out}");
}

#[test]
fn closed_channel_takes_answers_only() {
    let w = World::epic_x();
    let id = w.send(A1, "report", "r", &[]);
    assert_eq!(w.next_id(ORCH), id);
    w.ok(&["channel", "close", "epic:b/X"]);
    let args = [
        "send",
        "--from",
        A1,
        "--channel",
        "epic:b/X",
        "--kind",
        "notice",
        "--subject",
        "s",
    ];
    assert_eq!(w.fails(&args).0, 2);
    assert_eq!(w.fails(&["join", A2, "--role", "agent"]).0, 2);
    w.ok(&["answer", &id.to_string(), "--from", ORCH, "--body", "ок"]);
    assert_eq!(w.next(A1)["reply_to"], id);
}

#[test]
fn board_decision_reaches_the_named_agents() {
    let w = World::epic_x();
    let sent = w.json(&[
        "decision",
        "--from",
        ORCH,
        "--channel",
        "board:b",
        "--cards",
        "c-2",
        "--scope",
        "board",
        "--body",
        "qa заморожен\nдо пятницы",
    ]);
    assert_eq!(sent["recipients"], json!([A2]));
    let got = w.next(A2);
    assert_eq!(got["from"], ORCH);
    assert_eq!(got["scope"], "board");
    assert_eq!(got["subject"], "qa заморожен");
    assert_eq!(got["body"], "qa заморожен\nдо пятницы");
    let mismatch = [
        "decision",
        "--from",
        ORCH,
        "--channel",
        "board:b",
        "--cards",
        "c-2",
        "--scope",
        "card",
        "--body",
        "x",
    ];
    assert_eq!(w.fails(&mismatch).0, 1);
}

#[test]
fn next_prints_the_whole_event() {
    let w = World::epic_x();
    let id = w.send(
        A1,
        "question",
        "формат?",
        &[
            "--card",
            "c-1",
            "--body",
            "JSON или YAML",
            "--ref",
            "notes/q.md",
            "--blocking",
        ],
    );
    let cwd = std::fs::canonicalize(w.dir.path()).unwrap();
    let expected = format!(
        "#{id} question blocking · {A1} · epic:b/X · card c-1 · ждёт 0s\nформат?\n\nJSON или YAML\n\n\
         ref: {}/notes/q.md\n\nqueue: 0 new\n",
        cwd.display()
    );
    assert_eq!(w.ok(&["next", ORCH]), expected);
}

#[test]
fn unknown_board_is_refused() {
    let w = World::epic_x();
    assert_eq!(w.fails(&["join", "orch:ghost/X", "--role", "orch"]).0, 2);
    assert_eq!(w.fails(&["next", "orch:ghost/X"]).0, 2);
}

#[test]
fn broken_kanban_does_not_stop_a_known_board() {
    let mut w = World::epic_x();
    w.set_env("RELAY_KANBAN", "/nonexistent/kanban");
    let next = w.relay(&["next", &format!("orch:{TITLE}/X")]);
    assert_eq!(next.status.code(), Some(0));
    let warning = String::from_utf8(next.stderr).unwrap();
    assert!(
        warning.starts_with("warning: /nonexistent/kanban: "),
        "{warning}"
    );
    assert_eq!(w.fails(&["join", ORCH, "--role", "orch"]).0, 1);
}

#[test]
fn unknown_epic_and_card_do_not_enter() {
    let w = World::new();
    assert_eq!(w.fails(&["channel", "open", "epic:b/ghost"]).0, 2);
    w.ok(&["channel", "open", "epic:b/X"]);
    assert_eq!(w.fails(&["join", "agent:b/ghost", "--role", "agent"]).0, 2);
    assert_eq!(
        w.fails(&["join", "agent:b/d-1", "--role", "agent"]).0,
        1,
        "epic:b/Y не открыт"
    );
    w.ok(&[
        "join",
        "agent:b/free",
        "--role",
        "agent",
        "--channel",
        "epic:b/X",
    ]);
    let who = w.json(&["who", "--channel", "epic:b/X"]);
    assert_eq!(who.as_array().unwrap().len(), 1);
}

#[test]
fn usage_errors_do_not_look_like_refusals() {
    let w = World::epic_x();
    assert_eq!(w.relay(&["next"]).status.code(), Some(1));
    assert_eq!(w.relay(&["--help"]).status.code(), Some(0));
    assert_eq!(w.fails(&["next", "nobody"]).0, 1);
    assert_eq!(w.fails(&["next", "agent:b/d-1"]).0, 1, "не вошёл");
    assert_eq!(w.fails(&["show", "999"]).0, 1);
    let blocking_notice = [
        "send",
        "--from",
        A1,
        "--channel",
        "epic:b/X",
        "--kind",
        "notice",
        "--subject",
        "s",
        "--blocking",
    ];
    assert_eq!(w.fails(&blocking_notice).0, 1);
}

#[test]
fn commands_racing_to_start_the_daemon_get_one() {
    let w = World::without_daemon();
    let all: Vec<_> = (0..8).map(|_| w.background(&["who"])).collect();
    for one in all {
        assert_eq!(one.finish(), (0, String::new()));
    }
    // Лишние вышли по замку базы, победитель жив и отвечает.
    until("остался один relayd", || {
        w.spawned_daemons().len() == 1
    });
    let left = w.spawned_daemons();
    w.open_x();
    assert_eq!(w.spawned_daemons(), left);
}

#[test]
fn daemon_that_cannot_start_is_an_error() {
    let mut w = World::without_daemon();
    std::fs::write(w.path("file"), "").unwrap();
    let socket = w.path("file/relay.sock");
    w.set_env("RELAY_SOCKET", socket.to_str().unwrap());
    let (code, error) = w.fails(&["next", ORCH]);
    assert_eq!(code, 1);
    let log = w.path("state/relayd/relayd.log");
    let message = error["error"].as_str().unwrap();
    assert!(
        message.ends_with(&format!("лог: {}", log.display())),
        "{message}"
    );
}
