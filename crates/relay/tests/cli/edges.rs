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
    w.ok(&["join", "orch:1/Y", "--role", "orch"]);
    w.ok(&["join", "train:1/1", "--role", "train"]);
    let ask = |subject: &str| w.send("train:1/1", "question", subject, &["--channel", "board:1"]);
    let id = ask("кто держит qa?");
    assert_eq!(w.next_id(ORCH), id);
    assert_eq!(w.next_id("orch:1/Y"), id);
    let text = id.to_string();
    w.ok(&["answer", &text, "--from", "orch:1/Y", "--body", "я"]);
    assert_eq!(w.state(id, ORCH), "done");
    let late = w.fails(&["answer", &text, "--from", ORCH, "--body", "и я"]);
    assert_eq!(late.0, 2);
    let following = ask("а теперь?");
    assert_eq!(w.next_id(ORCH), following, "закрытое не держит очередь");
    assert_eq!(w.queue("train:1/1").len(), 1, "ответ один");
}

#[test]
fn cancel_frees_a_taken_item() {
    let w = World::epic_x();
    let id = w.send(A1, "question", "q", &["--blocking"]);
    assert_eq!(w.next_id(ORCH), id);
    let text = id.to_string();
    let foreign = w.fails(&["cancel", &text, "--from", A2]);
    assert_eq!(foreign.0, 2);
    assert_eq!(
        foreign.1["error"],
        format!("#{id} отправил {A1}: отозвать может только он")
    );
    assert_eq!(w.state(id, ORCH), "taken", "чужой cancel ничего не меняет");
    w.ok(&["cancel", &text, "--from", A1]);
    assert_eq!(w.state(id, ORCH), "cancelled");
    let answer = w.fails(&["answer", &text, "--from", ORCH, "--body", "поздно"]);
    assert_eq!(answer.0, 2);
    assert_eq!(w.next(ORCH)["empty"], true);
    assert_eq!(
        w.fails(&["cancel", &text, "--from", A1]).0,
        2,
        "отзывать больше нечего"
    );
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
    let who = w.json(&["who", "--channel", "epic:1/X"]);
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
        "epic:1/X",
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
            "epic:1/X",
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
    w.ok(&["channel", "close", "epic:1/X"]);
    let args = [
        "send",
        "--from",
        A1,
        "--channel",
        "epic:1/X",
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
        "board:1",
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
        "board:1",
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
        "#{id} question blocking · {A1} · epic:1/X · card c-1 · ждёт 0s\nформат?\n\nJSON или YAML\n\n\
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
    let join = w.relay(&["join", "orch:b/X", "--role", "orch"]);
    assert_eq!(join.status.code(), Some(0), "доску знает демон");
    assert_eq!(w.fails_code(&["join", "orch:ghost/X", "--role", "orch"]), 2);
    // id переводить не нужно: kanban не вызывается.
    let next = w.relay(&["next", ORCH]);
    assert_eq!((next.status.code(), next.stderr), (Some(0), vec![]));
}

#[test]
fn unknown_epic_and_card_do_not_enter() {
    let w = World::new();
    assert_eq!(w.fails(&["channel", "open", "epic:b/ghost"]).0, 2);
    w.ok(&["channel", "open", "epic:b/X"]);
    assert_eq!(w.fails(&["join", "agent:1/ghost", "--role", "agent"]).0, 2);
    assert_eq!(
        w.fails(&["join", "agent:1/d-1", "--role", "agent"]).0,
        1,
        "epic:1/Y не открыт"
    );
    w.ok(&[
        "join",
        "agent:1/free",
        "--role",
        "agent",
        "--channel",
        "epic:1/X",
    ]);
    let who = w.json(&["who", "--channel", "epic:1/X"]);
    assert_eq!(who.as_array().unwrap().len(), 1);
}

#[test]
fn usage_errors_do_not_look_like_refusals() {
    let w = World::epic_x();
    assert_eq!(w.relay(&["next"]).status.code(), Some(1));
    assert_eq!(w.relay(&["--help"]).status.code(), Some(0));
    assert_eq!(w.fails(&["next", "nobody"]).0, 1);
    assert_eq!(w.fails(&["next", "agent:1/d-1"]).0, 1, "не вошёл");
    assert_eq!(w.fails(&["show", "999"]).0, 1);
    let blocking_notice = [
        "send",
        "--from",
        A1,
        "--channel",
        "epic:1/X",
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

#[test]
fn boards_are_listed_with_their_ids() {
    let w = World::new();
    let empty = w.ok(&["boards"]);
    assert!(empty.starts_with("досок нет"), "{empty}");
    w.open_x();
    w.kanband.show_boards(&[("b2", "1")]);
    w.ok(&["channel", "open", "epic:b2/X"]);
    let folder = w.dir.path().display();
    assert_eq!(
        w.ok(&["boards"]),
        format!("1 {TITLE} · b · {folder}\n2 1 · b2 · {folder}\n")
    );
    // Число — id, даже если у другой доски такой title.
    assert_eq!(w.next("orch:1/X")["empty"], true);
    let unknown = w.fails(&["next", "orch:7/X"]);
    assert_eq!(unknown.0, 2);
    assert_eq!(unknown.1["error"], "доски с id 7 нет: relay boards");
}

#[test]
fn renamed_board_keeps_its_id() {
    let w = World::epic_x();
    w.kanband.show_boards(&[("b", "Renamed")]);
    let joined = w.json(&["join", "orch:Renamed/X", "--role", "orch"]);
    assert_eq!(joined["addr"], ORCH);
    let boards = w.json(&["boards"]);
    assert_eq!(boards.as_array().unwrap().len(), 1);
    assert_eq!(boards[0]["title"], "Renamed");
}

#[test]
fn agents_talk_to_each_other() {
    let w = World::epic_x();
    let id = w.send(A1, "question", "чей файл?", &["--to", A2, "--blocking"]);
    assert_eq!(w.next(ORCH)["empty"], true, "оркестратору копия не идёт");
    assert_eq!(w.next_id(A2), id);
    w.ok(&["answer", &id.to_string(), "--from", A2, "--body", "мой"]);
    let answer = w.next(A1);
    assert_eq!(
        (&answer["from"], &answer["body"]),
        (&json!(A2), &json!("мой"))
    );
    let log = w.json(&["log", "--epic", "1/X"]);
    let kinds: Vec<&serde_json::Value> =
        log.as_array().unwrap().iter().map(|e| &e["kind"]).collect();
    assert!(kinds.contains(&&json!("question")), "в истории эпика есть");
}

#[test]
fn repeated_acquire_applies_a_new_lease_only() {
    let w = World::epic_x();
    let acquire = |addr: &str, lease: &str| {
        w.relay(&["lock", "acquire", QA, "--holder", addr, "--lease", lease]);
        w.json(&["lock", "status", QA])["lease_until"].clone()
    };
    let first = acquire(A1, "10m");
    w.app().clock.advance(MIN);
    assert_eq!(acquire(A1, "10m"), first, "повтор срок не продлевает");
    w.relay(&["lock", "acquire", QA, "--holder", A1]);
    assert_eq!(w.json(&["lock", "status", QA])["lease_until"], first);
    assert_ne!(acquire(A1, "1h"), first);
    acquire(A2, "5m");
    acquire(A2, "2h");
    let released = w.ok(&["lock", "release", QA, "--holder", A1]);
    let start = format!("отпущено; сейчас: {QA} держит {A2} до ");
    assert!(released.starts_with(&start), "{released}");
    w.pass(MIN * 90);
    assert_eq!(
        w.json(&["lock", "status", QA])["holder"],
        A2,
        "срок из очереди"
    );
}

#[test]
fn join_after_absence_is_logged_as_a_return() {
    let w = World::epic_x();
    w.pass(MIN * 31);
    w.ok(&["join", A1, "--role", "agent"]);
    let log = w.json(&["log", "--card", "c-1"]);
    let subjects: Vec<&str> = log
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["subject"].as_str().unwrap())
        .collect();
    assert_eq!(subjects[subjects.len() - 2..], ["вернулся", "вошёл"]);
}

#[test]
fn decision_text_is_printed_once() {
    let w = World::epic_x();
    let body = "д".repeat(150);
    w.ok(&[
        "decision",
        "--from",
        ORCH,
        "--channel",
        "epic:1/X",
        "--cards",
        "c-1",
        "--scope",
        "card",
        "--body",
        &body,
    ]);
    let feed = w.json(&["feed", "--addr", A1]);
    assert_eq!(feed[0]["subject"], format!("{}…", "д".repeat(100)));
    let shown = w.ok(&["next", A1]);
    assert_eq!(
        shown.matches('д').count(),
        150 + "ждёт".matches('д').count(),
        "{shown}"
    );
}

#[test]
fn moved_card_leaves_the_channel_of_the_old_epic() {
    let w = World::epic_x();
    w.ok(&["channel", "open", "epic:b/Y"]);
    w.kanband.move_card("c-1", "Y");
    w.ok(&["join", A1, "--role", "agent"]);
    let members = |channel: &str| -> Vec<String> {
        let who = w.json(&["who", "--channel", channel]);
        let rows = who.as_array().unwrap().iter();
        rows.map(|p| p["addr"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(members("epic:1/X"), [A2, ORCH]);
    assert_eq!(members("epic:1/Y"), [A1]);
    // Канал, названный явно, остаётся.
    w.ok(&["join", A1, "--role", "agent", "--channel", "epic:1/X"]);
    assert_eq!(members("epic:1/X"), [A1, A2, ORCH]);
}

#[test]
fn second_leave_changes_nothing() {
    let w = World::epic_x();
    w.ok(&["leave", A1]);
    w.ok(&["leave", A1]);
    let log = w.json(&["log", "--card", "c-1"]);
    let events = log.as_array().unwrap().iter();
    assert_eq!(events.filter(|e| e["subject"] == "вышел").count(), 1);
}

#[test]
fn usage_error_is_json_when_asked() {
    let w = World::new();
    let (code, error) = w.fails(&["next"]);
    assert_eq!(code, 1);
    let text = error["error"].as_str().unwrap();
    assert!(text.contains("<ADDR>"), "{text}");
}

#[test]
fn holder_sees_that_the_lock_was_already_his() {
    let w = World::epic_x();
    let acquire = || w.ok(&["lock", "acquire", QA, "--holder", A1]);
    assert!(acquire().starts_with("выдана: "));
    assert!(acquire().starts_with("уже выдана тебе: "));
}

fn decide(w: &World, cards: &[&str], body: &str) -> serde_json::Value {
    let mut args = vec!["decision", "--from", ORCH, "--channel", "epic:1/X"];
    args.extend(["--scope", "epic", "--body", body, "--cards"]);
    args.extend(cards);
    w.json(&args)
}

#[test]
fn board_lock_is_one_under_every_name_of_the_board() {
    let w = World::epic_x();
    w.ok(&["lock", "acquire", "board:b/merge-train", "--holder", A1]);
    for name in ["board:1/merge-train", &format!("board:{TITLE}/merge-train")] {
        let second = w.relay(&["lock", "acquire", name, "--holder", A2]);
        assert_eq!(second.status.code(), Some(2), "{name}");
        assert_eq!(w.json(&["lock", "status", name])["holder"], A1);
        let log = w.json(&["log", "--resource", name]);
        assert_eq!(log[0]["subject"], "взята: board:1/merge-train");
    }
    w.ok(&["lock", "renew", "board:1/merge-train", "--holder", A1]);
    w.ok(&["lock", "release", "board:1/merge-train", "--holder", A1]);
    let status = w.json(&["lock", "status", "board:b/merge-train"]);
    assert_eq!(status["holder"], A2);
    let unknown = ["lock", "acquire", "board:nope/x", "--holder", A1];
    assert_eq!(w.fails_code(&unknown), 2);
    assert_eq!(w.fails(&["lock", "status", "board:1"]).0, 1);
}

#[test]
fn late_agent_gets_the_decisions_about_its_card_once() {
    let w = World::new();
    w.ok(&["channel", "open", "epic:b/X"]);
    w.ok(&["join", ORCH, "--role", "orch"]);
    let about_both = decide(&w, &["c-1", "c-2"], "D1: A");
    assert_eq!(about_both["recipients"], json!([]));
    decide(&w, &["c-2"], "только c-2");
    let withdrawn = decide(&w, &["c-1"], "передумали")["id"].to_string();
    w.ok(&["cancel", &withdrawn, "--from", ORCH]);
    assert_eq!(w.fails(&["cancel", &withdrawn, "--from", ORCH]).0, 2);
    assert!(w.json(&["show", &withdrawn])["cancelled_at"].is_string());

    let joined = w.json(&["join", A1, "--role", "agent"]);
    assert_eq!(joined["new"], 1);
    let id = about_both["id"].as_i64().unwrap();
    assert_eq!(w.next_id(A1), id);
    w.ok(&["ack", A1, &id.to_string()]);
    assert_eq!(w.json(&["join", A1, "--role", "agent"])["new"], 0);

    // Пропущенное между уходом и возвращением тоже приходит.
    w.ok(&["leave", A1]);
    let missed = decide(&w, &["c-1"], "D2: B")["id"].as_i64().unwrap();
    w.ok(&["join", A1, "--role", "agent"]);
    assert_eq!(w.next_id(A1), missed);
}

#[test]
fn late_agent_gets_board_decisions_but_not_from_a_closed_channel() {
    let w = World::epic_x();
    w.ok(&["leave", A1]);
    w.ok(&["channel", "open", "epic:b/Y"]);
    w.ok(&["join", A1, "--role", "agent", "--channel", "epic:b/Y"]);
    w.ok(&["leave", A1]);
    let publish = |channel: &str, scope: &str| {
        let mut args = vec!["decision", "--from", ORCH, "--channel", channel];
        args.extend(["--scope", scope, "--body", "D", "--cards", "c-1"]);
        w.json(&args)["id"].as_i64().unwrap()
    };
    publish("epic:1/Y", "epic");
    let whole_board = publish("board:1", "board");
    w.ok(&["channel", "close", "epic:1/Y"]);
    assert_eq!(w.json(&["join", A1, "--role", "agent"])["new"], 1);
    assert_eq!(w.next_id(A1), whole_board);
}

#[test]
fn publication_names_unread_events_of_its_recipients() {
    let w = World::epic_x();
    let report = w.send(A1, "report", "готово", &["--blocking"]);
    w.send(A2, "report", "другая карточка", &[]);
    let decision = decide(&w, &["c-1"], "D14: A");
    let expected = json!([{ "id": report, "kind": "report", "from": A1 }]);
    assert_eq!(decision["crossed"], expected);
    let got = w.next(ORCH);
    assert_eq!(got["id"], report);
    assert_eq!(got["decisions_after"], json!([decision["id"]]));

    let text = report.to_string();
    w.ok(&["answer", &text, "--from", ORCH, "--body", "учти D14"]);
    assert_eq!(w.next(A1)["kind"], "decision");
    let fresh = w.send(A1, "report", "с D14", &["--blocking"]);
    let second = w.next(ORCH);
    let second = if second["id"] == fresh {
        second
    } else {
        let other = second["id"].to_string();
        w.json(&["answer", &other, "--from", ORCH, "--body", "ок", "--next"])
    };
    assert_eq!(second["id"], fresh);
    assert_eq!(second["decisions_after"], json!(null));
}

#[test]
fn ref_changed_after_sending_is_reported() {
    let w = World::epic_x();
    let file = w.path("report.md");
    std::fs::write(&file, "раз").unwrap();
    let id = w
        .send(A1, "report", "r", &["--ref", "report.md"])
        .to_string();
    assert_eq!(w.json(&["show", &id])["ref_state"], json!(null));
    std::fs::write(&file, "два").unwrap();
    assert_eq!(w.json(&["show", &id])["ref_state"], "changed");
    let shown = w.ok(&["next", ORCH]);
    assert!(shown.contains("файл изменён после отправки"), "{shown}");
    std::fs::remove_file(&file).unwrap();
    assert_eq!(w.json(&["show", &id])["ref_state"], "missing");
}

#[test]
fn held_item_does_not_block_the_queue() {
    let w = World::epic_x();
    let first = w.send(A1, "question", "к пользователю", &["--blocking"]);
    let second = w.send(A2, "question", "к оркестратору", &["--blocking"]);
    assert_eq!(w.next_id(ORCH), first);
    let (id, other) = (first.to_string(), second.to_string());
    let next = w.json(&["hold", ORCH, &id, "--next"]);
    assert_eq!(next["id"], second);
    assert_eq!(next["held"], json!([first]));
    assert_eq!(w.fails(&["hold", ORCH, &id]).0, 2, "уже отложено");
    let refused = w.fails(&["next", ORCH]);
    assert_eq!(refused.1["open"], second, "открытый по-прежнему один");

    // Новая сессия на том же адресе.
    w.ok(&["join", ORCH, "--role", "orch", "--session", "t2"]);
    let who = w.json(&["who", "--channel", "epic:1/X"]);
    let orch = who.as_array().unwrap().iter().find(|p| p["addr"] == ORCH);
    assert_eq!(orch.unwrap()["held"], json!([first]));

    w.ok(&["answer", &other, "--from", ORCH, "--body", "сам"]);
    w.pass(MIN * 31);
    let waits = format!("{A1} ждёт ответа");
    let notices = w.notices();
    assert!(notices.iter().any(|n| n.contains(&waits)), "{notices:?}");
    w.ok(&["answer", &id, "--from", ORCH, "--body", "пользователь: A"]);
    assert_eq!(w.next(A1)["reply_to"], first);
    assert_eq!(w.next(ORCH)["held"], json!(null));
}

#[test]
fn only_items_that_need_an_answer_are_held() {
    let w = World::epic_x();
    let notice = w.send(A1, "notice", "n", &[]).to_string();
    assert_eq!(w.fails(&["hold", ORCH, &notice]).0, 2, "ещё new");
    w.next(ORCH);
    assert_eq!(w.fails(&["hold", ORCH, &notice]).0, 2, "notice — ack");
}

#[test]
fn next_names_agents_that_left_without_waking_the_orchestrator() {
    let w = World::epic_x();
    w.next(ORCH);
    let mut wait = w.wait(&[ORCH]);
    w.ok(&["leave", A1]);
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(wait.is_running(), "leave не будит");
    assert_eq!(w.next(ORCH)["left"], json!([A1]));
    assert_eq!(w.next(ORCH)["left"], json!(null), "один раз");
}

#[test]
fn second_session_of_the_holder_is_warned() {
    let w = World::epic_x();
    let join =
        |session: &str| w.ok(&["join", "train:1/4", "--role", "train", "--session", session]);
    let acquire = ["lock", "acquire", "board:1/merge-train", "--holder"];
    let acquire = [&acquire[..], &["train:1/4"]].concat();
    join("t1");
    assert_eq!(w.json(&acquire)["other_session"], json!(null));
    assert_eq!(
        w.json(&acquire)["other_session"],
        json!(null),
        "та же сессия"
    );
    join("t2");
    let second = w.json(&acquire);
    assert_eq!(second["granted"], true, "перезапуск не теряет блокировку");
    assert_eq!(second["other_session"], "t1");
    let shown = w.ok(&acquire);
    assert!(shown.contains("другая сессия, t1"), "{shown}");
}

#[test]
fn one_message_goes_to_several_named_recipients() {
    let w = World::epic_x();
    w.ok(&["join", "train:1/1", "--role", "train"]);
    let id = w.send(ORCH, "question", "кто?", &["--to", A1, A2, A1]);
    let shown = w.json(&["show", &id.to_string()]);
    assert_eq!(shown["to"], format!("{A1}, {A2}"));
    assert_eq!(w.queue("train:1/1"), []);
    assert_eq!(w.next_id(A1), id);
    assert_eq!(w.next_id(A2), id);
    w.ok(&["answer", &id.to_string(), "--from", A1, "--body", "я"]);
    assert_eq!(w.state(id, A2), "done");

    // Неизвестный адресат отменяет всю отправку.
    let mut args = vec!["send", "--from", ORCH, "--channel", "epic:1/X"];
    args.extend(["--kind", "notice", "--subject", "n", "--to", A1]);
    args.extend(["--to", "agent:1/free"]);
    assert_eq!(w.fails(&args).0, 1);
    assert_eq!(
        w.queue(A1),
        [(id, "done".to_owned())],
        "только прежний вопрос"
    );
}
