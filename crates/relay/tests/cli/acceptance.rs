//! Критерии готовности SPEC § 8: по тесту на критерий, номер — в имени.

use crate::common::{A1, A2, DAY, MIN, ORCH, TITLE, World, link_stub, until};
use serde_json::Value;

const QA: &str = "repo:back/qa";

fn ids(events: &Value) -> Vec<i64> {
    let events = events.as_array().unwrap().iter();
    events.map(|e| e["id"].as_i64().unwrap()).collect()
}

/// `answer` или `ack` с `--next` — по виду открытого элемента.
fn close_and_next(w: &World, addr: &str, open: &Value) -> Value {
    let id = open["id"].to_string();
    match open["kind"].as_str().unwrap() {
        "question" | "assessment" | "report" => {
            w.json(&["answer", &id, "--from", addr, "--body", "ок", "--next"])
        }
        _ => w.json(&["ack", addr, &id, "--next"]),
    }
}

#[test]
fn a01_ten_sends_one_wakeup_ten_nexts_in_rank_order() {
    let w = World::epic_x();
    let wait = w.wait(&[ORCH]);
    let mut sent = vec![w.send(A1, "notice", "0", &[])];
    assert_eq!(wait.finish(), (0, "inbox: 1 new, top=notice\n".into()));

    let rest: [(&str, &[&str]); 9] = [
        ("report", &[]),
        ("assessment", &[]),
        ("question", &["--blocking"]),
        ("notice", &[]),
        ("question", &[]),
        ("report", &["--blocking"]),
        ("assessment", &[]),
        ("report", &[]),
        ("notice", &[]),
    ];
    for (i, (kind, extra)) in rest.iter().enumerate() {
        let from = if i % 2 == 0 { A1 } else { A2 };
        sent.push(w.send(from, kind, &(i + 1).to_string(), extra));
    }

    let mut got = Vec::new();
    let mut item = w.next(ORCH);
    while item["empty"] != true {
        got.push(item["id"].as_i64().unwrap());
        item = close_and_next(&w, ORCH, &item);
    }
    let expected: Vec<i64> = [3, 6, 1, 5, 8, 2, 7, 0, 4, 9].map(|i| sent[i]).into();
    assert_eq!(got, expected);
    assert_eq!(item["queue"]["new"], 0);
    assert_eq!(w.ok(&["next", ORCH]), "пусто\nqueue: 0 new\n");
}

#[test]
fn a02_queue_does_not_need_a_listener() {
    let w = World::epic_x();
    let first = w.send(A1, "report", "a", &[]);
    let second = w.send(A2, "report", "b", &[]);
    let wait = w.background(&["wait", ORCH]);
    assert_eq!(wait.finish(), (0, "inbox: 2 new, top=report\n".into()));
    assert_eq!(w.next_id(ORCH), first);
    let next = w.json(&[
        "answer",
        &first.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
        "--next",
    ]);
    assert_eq!(next["id"], second);
}

#[test]
fn a03_open_item_blocks_next_until_closed() {
    let w = World::epic_x();
    let report = w.send(A1, "report", "r", &[]);
    let notice = w.send(A1, "notice", "n", &[]);
    let question = w.send(A1, "assessment", "a", &[]);
    assert_eq!(w.next_id(ORCH), report);
    // Новое, более срочное входящее открытый элемент не вытесняет.
    let urgent = w.send(A2, "question", "q", &["--blocking"]);
    let (code, error) = w.fails(&["next", ORCH]);
    assert_eq!((code, error["open"].as_i64()), (2, Some(report)));

    w.ok(&[
        "answer",
        &report.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
    ]);
    assert_eq!(w.next_id(ORCH), urgent);
    let next = w.json(&[
        "answer",
        &urgent.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
        "--next",
    ]);
    assert_eq!(next["id"], question);
    assert_eq!(next["queue"]["new"], 1);
    w.ok(&[
        "answer",
        &question.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
    ]);
    assert_eq!(w.next_id(ORCH), notice);
    w.ok(&["ack", ORCH, &notice.to_string()]);
    assert_eq!(w.next(ORCH)["empty"], true);
}

#[test]
fn a04_rank_by_class_then_aging() {
    let w = World::epic_x();
    let notice = w.send(A1, "notice", "n", &[]);
    let report = w.send(A1, "report", "r", &[]);
    let question = w.send(A1, "question", "q", &["--blocking"]);
    let mut item = w.next(ORCH);
    let mut got = Vec::new();
    while item["empty"] != true {
        got.push(item["id"].as_i64().unwrap());
        item = close_and_next(&w, ORCH, &item);
    }
    assert_eq!(got, [question, report, notice]);

    let old_notice = w.send(A1, "notice", "ждёт давно", &[]);
    w.app().clock.advance(MIN * 19);
    let report = w.send(A1, "report", "свежий", &[]);
    assert_eq!(w.next_id(ORCH), report, "меньше 2A: notice ещё ниже");
    w.app().clock.advance(MIN * 2);
    let fresh = w.send(A1, "report", "свежий", &[]);
    let next = w.json(&[
        "answer",
        &report.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
        "--next",
    ]);
    assert_eq!(next["id"], old_notice);
    assert_eq!(next["waited"], 21 * 60);
    let next = w.json(&["ack", ORCH, &old_notice.to_string(), "--next"]);
    assert_eq!(next["id"], fresh);
}

#[test]
fn a05_new_session_continues_with_the_open_item() {
    let w = World::epic_x();
    let id = w.send(A1, "report", "r", &["--body", "полный текст"]);
    assert_eq!(w.next_id(ORCH), id);
    w.ok(&["join", ORCH, "--role", "orch", "--session", "new"]);
    let (code, error) = w.fails(&["next", ORCH]);
    assert_eq!((code, error["open"].as_i64()), (2, Some(id)));
    let shown = w.json(&["show", &id.to_string()]);
    assert_eq!(shown["body"], "полный текст");
    assert_eq!(shown["deliveries"][0]["recipient"], ORCH);
    assert_eq!(shown["deliveries"][0]["state"], "taken");
}

#[test]
fn a06_ack_is_refused_where_an_answer_is_due() {
    let w = World::epic_x();
    for kind in ["question", "assessment", "report"] {
        let id = w.send(A1, kind, "s", &[]);
        assert_eq!(w.next_id(ORCH), id);
        let (code, _) = w.fails(&["ack", ORCH, &id.to_string()]);
        assert_eq!(code, 2, "{kind}");
        assert_eq!(w.state(id, ORCH), "taken");
        w.ok(&["answer", &id.to_string(), "--from", ORCH, "--body", "ок"]);
    }
}

#[test]
fn a07_epics_are_isolated_and_board_reaches_all_orchestrators() {
    let w = World::epic_x();
    w.ok(&["channel", "open", "epic:b/Y"]);
    w.ok(&["join", "orch:1/Y", "--role", "orch"]);
    w.ok(&["join", "agent:1/d-1", "--role", "agent"]);
    w.ok(&["join", "train:1/1", "--role", "train"]);

    let report = w.send(A1, "report", "по X", &[]);
    let decided = w.json(&[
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
        "делаем так",
    ]);
    assert_eq!(decided["recipients"], serde_json::json!([A1]));
    assert_eq!(w.queue("orch:1/Y"), []);
    assert_eq!(w.queue("agent:1/d-1"), []);
    assert_eq!(w.queue(A2), []);

    let start = w.send(
        "train:1/1",
        "notice",
        "старт трейна",
        &["--channel", "board:1"],
    );
    assert_eq!(w.queue("orch:1/Y"), [(start, "new".into())]);
    assert_eq!(w.queue("agent:1/d-1"), []);
    assert_eq!(w.queue("train:1/1"), []);
    let expected = [report, start].map(|id| (id, "new".to_owned()));
    assert_eq!(w.queue(ORCH), expected);
}

/// Возвращает вывод `wait` агента после ответа.
fn blocking_question(w: &World) -> String {
    let question = w.send(A1, "question", "как быть?", &["--blocking"]);
    let mut wait = w.wait(&[A1]);
    w.pass(MIN * 45);
    assert!(wait.is_running(), "ожидание дольше 30 мин не обрывается");
    assert_eq!(w.next_id(ORCH), question);
    w.ok(&[
        "answer",
        &question.to_string(),
        "--from",
        ORCH,
        "--body",
        "вот так",
    ]);
    let (code, line) = wait.finish();
    assert_eq!(code, 0);
    let answer = w.next(A1);
    assert_eq!(answer["kind"], "answer");
    assert_eq!(answer["reply_to"], question);
    assert_eq!(answer["from"], ORCH);
    assert_eq!(answer["to"], A1);
    assert_eq!(answer["channel"], "epic:1/X");
    assert_eq!(answer["body"], "вот так");
    w.ok(&["ack", A1, &answer["id"].to_string()]);
    line
}

#[test]
fn a08_blocking_question_wakes_the_agent_with_the_answer() {
    let w = World::epic_x();
    assert_eq!(blocking_question(&w), "inbox: 1 new, top=answer\n");
}

#[test]
fn a09_second_train_waits_for_the_lock() {
    let w = World::epic_x();
    for train in ["train:1/1", "train:1/2"] {
        w.ok(&["join", train, "--role", "train"]);
    }
    w.ok(&["lock", "acquire", QA, "--holder", "train:1/1", "--wait"]);
    let mut second = w.background(&["lock", "acquire", QA, "--holder", "train:1/2", "--wait"]);
    until("второй трейн в очереди", || {
        w.json(&["lock", "status", QA])["queue"] == serde_json::json!(["train:1/2"])
    });
    assert!(second.is_running());
    w.ok(&["lock", "release", QA, "--holder", "train:1/1"]);
    let (code, out) = second.finish();
    assert_eq!(code, 0);
    assert!(
        out.starts_with(&format!("выдана: {QA} держит train:1/2 до ")),
        "{out}"
    );
    // Сигнал — выход команды; ни трейнам, ни оркестратору писем нет.
    assert_eq!(w.json(&["feed"]), serde_json::json!([]));
}

#[test]
fn a10_train_result_reaches_the_orchestrator_of_the_epic() {
    let w = World::epic_x();
    w.ok(&["join", "train:1/1", "--role", "train"]);
    let id = w.send("train:1/1", "notice", "c-1 влита", &["--card", "c-1"]);
    let item = w.next(ORCH);
    assert_eq!(item["id"], id);
    assert_eq!(
        item["to"],
        Value::Null,
        "адрес оркестратора трейн не указывал"
    );
    assert_eq!(item["card"], "c-1");
    assert_eq!(item["epic"], "X");
}

#[test]
fn a11_missing_participant_is_reported_once_per_absence() {
    let w = World::epic_x();
    let open = w.send(A1, "report", "открыт", &[]);
    assert_eq!(w.next_id(ORCH), open);
    let waiting = w.send(A2, "report", "ждёт", &[]);
    w.pass(MIN * 29);
    assert_eq!(w.notices(), [] as [&str; 0]);
    w.pass(MIN * 2);
    let first = "orch:1/X отсутствует | входящих: 1, из них blocking: 0; молчит 31m";
    assert_eq!(w.notices(), [first]);
    w.pass(MIN * 120);
    assert_eq!(w.notices(), [first], "повтора до возвращения нет");
    let expected = [(open, "taken".to_owned()), (waiting, "new".to_owned())];
    assert_eq!(w.queue(ORCH), expected);

    w.ok(&[
        "answer",
        &open.to_string(),
        "--from",
        ORCH,
        "--body",
        "вернулся",
    ]);
    w.pass(MIN * 31);
    // A1 всё это время молчал, а теперь у него лежит ответ.
    let agent = format!("{A1} отсутствует | входящих: 1, из них blocking: 0; молчит 3h02m");
    let mut notices = w.notices();
    notices.sort();
    assert_eq!(notices, [&agent, first, first], "новое отсутствие — новое");
}

#[test]
fn a12_overdue_blocking_question_is_reported_once() {
    let w = World::epic_x();
    // Обычный вопрос уведомления не даёт, сколько бы ни ждал.
    let plain = w.send(A2, "question", "не срочно", &[]);
    let id = w.send(A1, "question", "как быть?", &["--blocking"]);
    w.pass(MIN * 29);
    // Оркестратор на месте, но занят другим: оба состарились до класса 1, старший первый.
    assert_eq!(w.next_id(ORCH), plain);
    assert_eq!(w.notices(), [] as [&str; 0]);
    w.pass(MIN * 2);
    let expected = format!("{A1} ждёт ответа 31m | #{id} «как быть?», отвечает {ORCH}");
    assert_eq!(w.notices(), [expected.as_str()]);
    w.pass(MIN * 20);
    assert_eq!(w.notices(), [expected.as_str()]);
    assert_eq!(w.state(plain, ORCH), "taken");
}

#[test]
fn a13_silent_agent_shows_up_as_stale() {
    let w = World::epic_x();
    let note = w.send(ORCH, "notice", "учти", &["--to", A1]);
    assert_eq!(w.next(ORCH)["stale"], serde_json::json!([]));
    w.pass(MIN * 31);
    // A2 и оркестратор тоже молчат, но входящих у них нет.
    let notice = format!("{A1} отсутствует | входящих: 1, из них blocking: 0; молчит 31m");
    assert_eq!(w.notices(), [notice.as_str()]);
    w.pass(MIN);
    assert_eq!(w.notices(), [notice.as_str()], "одно на отсутствие");
    let who = w.json(&["who"]);
    let agent = who.as_array().unwrap().iter().find(|p| p["addr"] == A1);
    let last_seen = &agent.unwrap()["last_seen"];
    // A2 тоже молчит, но за ним ничего нет.
    assert_eq!(
        w.next(ORCH)["stale"],
        serde_json::json!([{
            "addr": A1, "last_seen": last_seen, "holds": { "inbox": [note], "locks": [] }
        }])
    );
    assert_eq!(w.queue(A1), [(note, "new".into())]);
    let agent_after = w.json(&["who"]);
    let after = agent_after.as_array().unwrap().iter();
    let after = after.clone().find(|p| p["addr"] == A1).unwrap();
    assert_eq!(after["state"], "joined");
    assert_eq!(after["last_seen"], *last_seen);
    assert_eq!(w.next_id(A1), note, "вернулся — очередь на месте");
    assert_eq!(w.next(ORCH)["stale"], serde_json::json!([]));
}

#[test]
fn a14_lost_lease_passes_the_lock_on() {
    let w = World::epic_x();
    for train in ["train:1/1", "train:1/2"] {
        w.ok(&["join", train, "--role", "train"]);
    }
    w.ok(&["lock", "acquire", QA, "--holder", "train:1/1"]);
    let second = w.background(&["lock", "acquire", QA, "--holder", "train:1/2", "--wait"]);
    until("второй трейн в очереди", || {
        w.json(&["lock", "status", QA])["queue"] == serde_json::json!(["train:1/2"])
    });
    w.pass(MIN * 31);
    assert_eq!(second.finish().0, 0);
    assert_eq!(w.json(&["lock", "status", QA])["holder"], "train:1/2");
    let lost = w.next("train:1/1");
    assert_eq!(lost["kind"], "lock");
    assert_eq!(lost["subject"], format!("утрачена по lease: {QA}"));
    let (code, _) = w.fails(&["lock", "renew", QA, "--holder", "train:1/1"]);
    assert_eq!(code, 2);
}

#[test]
fn a15_open_waits_survive_a_daemon_restart() {
    for graceful in [true, false] {
        let mut w = World::epic_x();
        let open = w.send(A1, "report", "открыт", &[]);
        assert_eq!(w.next_id(ORCH), open);
        let kept = w.send(ORCH, "notice", "лежит", &["--to", A2]);
        let mut orch = w.wait(&[ORCH]);
        let mut agent = w.wait(&[A1]);

        w.stop_daemon(graceful);
        assert!(orch.is_running() && agent.is_running());
        w.start_daemon(std::time::Duration::ZERO);
        w.until_waiting(&[ORCH, A1]);
        assert!(orch.is_running() && agent.is_running());

        assert_eq!(w.queue(ORCH), [(open, "taken".into())]);
        assert_eq!(w.queue(A2), [(kept, "new".into())]);
        w.send(A2, "question", "после перезапуска", &[]);
        assert_eq!(orch.finish(), (0, "inbox: 1 new, top=question\n".into()));
        w.ok(&["answer", &open.to_string(), "--from", ORCH, "--body", "ок"]);
        assert_eq!(agent.finish(), (0, "inbox: 1 new, top=answer\n".into()));
    }
}

/// Критерии 1, 2 и 8 подряд; вывод команд, где нет времени и id.
fn scenario(w: &World) -> Vec<String> {
    w.open_x();
    let wait = w.wait(&[ORCH]);
    w.send(A1, "report", "r", &[]);
    let mut out = vec![wait.finish().1];
    w.send(A2, "notice", "n", &[]);
    out.push(w.background(&["wait", ORCH]).finish().1);
    let mut item = w.next(ORCH);
    while item["empty"] != true {
        out.push(item["kind"].to_string());
        item = close_and_next(w, ORCH, &item);
    }
    // Ответ на отчёт лежит у агента: разобрать до вопроса.
    let answer = w.next_id(A1);
    w.ok(&["ack", A1, &answer.to_string()]);
    out.push(blocking_question(w));
    out
}

#[test]
fn a16_herdr_makes_no_difference() {
    let expected = [
        "inbox: 1 new, top=report\n",
        "inbox: 2 new, top=report\n",
        "\"report\"",
        "\"notice\"",
        "inbox: 1 new, top=answer\n",
    ];
    assert_eq!(scenario(&World::new()), expected, "обычный терминал");

    let mut herdr = World::new();
    link_stub(herdr.dir.path(), "hc");
    herdr.set_env("HC_TERMINAL_ID", "t99");
    assert_eq!(scenario(&herdr), expected, "терминал herdr");
    assert!(!herdr.path("hc.log").exists(), "hc не вызывался");
}

#[test]
fn a17_long_body_is_refused() {
    let w = World::epic_x();
    let send = |body: &str| {
        w.relay(&[
            "send",
            "--from",
            A1,
            "--channel",
            "epic:1/X",
            "--kind",
            "report",
            "--subject",
            "s",
            "--body",
            body,
        ])
        .status
        .code()
    };
    // Предел в байтах, не в символах: «я» — два байта.
    assert_eq!(send(&"я".repeat(1024)), Some(0));
    assert_eq!(send(&("я".repeat(1024) + "z")), Some(2));
    assert_eq!(w.queue(ORCH).len(), 1);
}

#[test]
fn a18_unknown_card_is_refused() {
    let w = World::epic_x();
    let (code, error) = w.fails(&[
        "send",
        "--from",
        A1,
        "--channel",
        "epic:1/X",
        "--kind",
        "report",
        "--subject",
        "s",
        "--card",
        "ghost",
    ]);
    assert_eq!(code, 2);
    assert_eq!(error["error"], "карточки ghost нет в kanband");
    let decision = [
        "decision",
        "--from",
        ORCH,
        "--channel",
        "epic:1/X",
        "--cards",
        "c-1",
        "ghost",
        "--scope",
        "card",
        "--body",
        "x",
    ];
    assert_eq!(w.fails(&decision).0, 2);
    assert_eq!(w.queue(ORCH), []);
}

#[test]
fn a19_done_and_divergence_cancel_open_items() {
    let w = World::epic_x();
    let own = w.send(ORCH, "notice", "агенту", &["--to", A1]);
    let taken = w.send(A1, "question", "взят", &["--card", "c-1", "--blocking"]);
    assert_eq!(w.next_id(ORCH), taken);
    let new = w.send(A1, "report", "лежит", &["--card", "c-1"]);
    let other = w.send(A2, "report", "другая карточка", &["--card", "c-2"]);

    w.kanband.close_card("c-1", "done");
    until("входящие c-1 отменены", || {
        w.state(new, ORCH) == "cancelled"
    });
    assert_eq!(w.state(taken, ORCH), "cancelled");
    assert_eq!(w.state(own, A1), "cancelled");
    assert_eq!(w.state(other, ORCH), "new");

    // Итог трейна после закрытия карточки доходит.
    w.ok(&["join", "train:1/1", "--role", "train"]);
    let result = w.send("train:1/1", "notice", "c-1 влита", &["--card", "c-1"]);
    w.kanband.close_card("c-2", "divergence");
    until("входящие c-2 отменены", || {
        w.state(other, ORCH) == "cancelled"
    });
    assert_eq!(w.state(result, ORCH), "new");
    assert_eq!(
        w.next_id(ORCH),
        result,
        "отменённый taken не держит очередь"
    );
}

#[test]
fn a20_old_events_go_open_ones_stay() {
    let w = World::epic_x();
    let closed = w.send(A1, "report", "закрыт", &[]);
    assert_eq!(w.next_id(ORCH), closed);
    let answered = w.json(&[
        "answer",
        &closed.to_string(),
        "--from",
        ORCH,
        "--body",
        "ок",
    ]);
    let answer = answered["answer"].as_i64().unwrap();
    w.next(A1);
    w.ok(&["ack", A1, &answer.to_string()]);
    let taken = w.send(A1, "report", "взят", &[]);
    assert_eq!(w.next_id(ORCH), taken);
    let new = w.send(A1, "report", "лежит", &[]);

    let messages = |w: &World| -> Vec<i64> {
        let log = w.json(&["log", "--epic", "X"]);
        let events = log.as_array().unwrap().iter();
        events
            .filter(|e| e["kind"] != "presence")
            .map(|e| e["id"].as_i64().unwrap())
            .collect()
    };
    w.pass(DAY * 14 - MIN);
    let joins = |w: &World| {
        let log = w.json(&["log", "--epic", "X"]);
        let events = log.as_array().unwrap().iter();
        events.filter(|e| e["subject"] == "вошёл").count()
    };
    assert_eq!(messages(&w), [closed, answer, taken, new]);
    assert_eq!(joins(&w), 3, "журнал за срок полон");
    w.pass(MIN * 2);
    assert_eq!(messages(&w), [taken, new]);
    assert_eq!(joins(&w), 0);
}

#[test]
fn a21_epic_log_restores_the_history() {
    let w = World::epic_x();
    w.ok(&["channel", "open", "epic:b/Y"]);
    w.ok(&["join", "orch:1/Y", "--role", "orch"]);
    // Трейн в канале эпика, но не участник эпика: его присутствие в хронологию не входит.
    let train = ["join", "train:1/1", "--role", "train"];
    w.ok(&[&train[..], &["--channel", "epic:1/X"]].concat());
    let question = w.send(
        A1,
        "question",
        "формат?",
        &["--card", "c-1", "--body", "JSON или YAML", "--blocking"],
    );
    w.next(ORCH);
    w.ok(&[
        "decision",
        "--from",
        ORCH,
        "--channel",
        "epic:1/X",
        "--cards",
        "c-1",
        "c-2",
        "--scope",
        "epic",
        "--body",
        "JSON",
    ]);
    let id = question.to_string();
    w.ok(&["answer", &id, "--from", ORCH, "--body", "JSON, см. решение"]);
    w.ok(&["lock", "acquire", QA, "--holder", A1]);
    w.ok(&["lock", "release", QA, "--holder", A1]);
    // Чужой эпик в выборку не попадает.
    let foreign = w.send(ORCH, "notice", "чужое", &["--channel", "direct:orch:1/Y"]);
    assert_eq!(w.next_id("orch:1/Y"), foreign);
    w.ok(&["ack", "orch:1/Y", &foreign.to_string()]);
    let _others_are_here = w.wait(&["orch:1/Y"]);
    w.pass(MIN * 31);
    w.next(A1);

    let log = w.json(&["log", "--epic", "X"]);
    let log = log.as_array().unwrap();
    let text = |e: &Value, key: &str| e[key].as_str().unwrap().to_owned();
    let mut lines: Vec<String> = log
        .iter()
        .map(|e| {
            format!(
                "{} {}: {}",
                text(e, "kind"),
                text(e, "from"),
                text(e, "subject")
            )
        })
        .collect();
    // Трое ушли в отсутствие одним проходом, порядок — по адресу в БД.
    lines[6..9].sort();
    assert_eq!(
        lines,
        [
            "presence orch:1/X: вошёл",
            "presence agent:1/c-1: вошёл",
            "presence agent:1/c-2: вошёл",
            "question agent:1/c-1: формат?",
            "decision orch:1/X: JSON",
            "answer orch:1/X: re: формат?",
            "presence agent:1/c-1: отсутствует: без wait и команд 31m",
            "presence agent:1/c-2: отсутствует: без wait и команд 31m",
            "presence orch:1/X: отсутствует: без wait и команд 31m",
            "presence agent:1/c-1: вернулся",
        ]
    );
    assert_eq!(log[3]["body"], "JSON или YAML");
    assert_eq!(log[3]["deliveries"][0]["state"], "done");
    assert_eq!(log[4]["cards"], serde_json::json!(["c-1", "c-2"]));
    assert_eq!(log[5]["reply_to"], question);
    let by_card = w.json(&["log", "--card", "c-1"]);
    let mut kinds = by_card.as_array().unwrap().iter().map(|e| &e["kind"]);
    assert!(kinds.all(|kind| kind != "lock"), "{by_card}");
    assert_eq!(ids(&w.json(&["log", "--card", "c-2"])).len(), 3);
}

#[test]
fn a22_lock_not_granted_is_exit_2_and_resource_has_a_history() {
    let w = World::epic_x();
    let acquire = |holder: &str| w.relay(&["--json", "lock", "acquire", QA, "--holder", holder]);
    assert_eq!(acquire(A1).status.code(), Some(0));
    assert_eq!(acquire(A1).status.code(), Some(0), "повтор держателя");
    let queued = acquire(A2);
    assert_eq!(queued.status.code(), Some(2));
    let status: Value = serde_json::from_slice(&queued.stdout).unwrap();
    assert_eq!(status["granted"], false);
    assert_eq!(status["place"], 1);
    assert_eq!(status["holder"], A1);
    assert_eq!(status["queue"], serde_json::json!([A2]));

    // Участник другой доски стоит в той же очереди.
    w.kanband.show_boards(&[("other", "Other")]);
    w.ok(&["join", "train:other/1", "--role", "train"]);
    assert_eq!(acquire("train:other/1").status.code(), Some(2));

    w.ok(&["lock", "release", QA, "--holder", A1]);
    w.pass(MIN * 31);
    w.ok(&["lock", "acquire", "stand:qa", "--holder", A1]);

    let log = w.json(&["log", "--resource", QA]);
    let events = log.as_array().unwrap().iter();
    let history: Vec<(&str, &str)> = events
        .map(|e| (e["subject"].as_str().unwrap(), e["to"].as_str().unwrap()))
        .collect();
    assert_eq!(
        history,
        [
            ("взята: repo:back/qa", A1),
            ("освобождена: repo:back/qa", A1),
            ("выдана: repo:back/qa", A2),
            ("утрачена по lease: repo:back/qa", A2),
            ("выдана: repo:back/qa", "train:2/1"),
        ]
    );
}

#[test]
fn a23_decision_goes_to_the_named_agents_not_to_its_publisher() {
    let w = World::epic_x();
    let decision = |from: &str| {
        w.relay(&[
            "--json",
            "decision",
            "--from",
            from,
            "--channel",
            "epic:1/X",
            "--cards",
            "c-1",
            "--scope",
            "card",
            "--body",
            "делаем так",
        ])
    };
    w.app().clock.advance(MIN * 10);
    let sent = decision(ORCH);
    assert_eq!(sent.status.code(), Some(0));
    let sent: Value = serde_json::from_slice(&sent.stdout).unwrap();
    assert_eq!(sent["recipients"], serde_json::json!([A1]));
    assert_eq!(w.queue(ORCH), []);
    assert_eq!(w.queue(A2), []);
    let got = w.next(A1);
    assert_eq!(got["id"], sent["id"]);
    assert_eq!(got["kind"], "decision");
    assert_eq!(got["from"], ORCH);
    // Команда — признак присутствия: с неё прошло 25 минут, с join — 35.
    w.pass(MIN * 25);
    let who = w.json(&["who"]);
    let absent = |addr: &str| {
        let mut all = who.as_array().unwrap().iter();
        all.find(|p| p["addr"] == addr).unwrap()["absent"].clone()
    };
    assert_eq!((absent(ORCH), absent(A2)), (false.into(), true.into()));

    assert_eq!(
        decision(A1).status.code(),
        Some(1),
        "агент решений не публикует"
    );
}

#[test]
fn a24_id_title_and_board_id_are_one_board() {
    let w = World::epic_x();
    let titled = format!("orch:{TITLE}/X");
    let joined = w.json(&["join", &titled, "--role", "orch", "--session", "s2"]);
    assert_eq!(joined["addr"], ORCH);
    assert_eq!(
        joined["channels"],
        serde_json::json!(["epic:1/X", "board:1"])
    );
    let channel = format!("epic:{TITLE}/X");
    let agent = format!("agent:{TITLE}/c-1");
    let id = w.send(&agent, "question", "q", &["--channel", &channel]);
    assert_eq!(w.queue(ORCH), [(id, "new".into())]);

    // Вне папки проекта title переводит демон.
    w.kanband.show_boards(&[]);
    assert_eq!(w.next_id(&titled), id);
    assert_eq!(w.fails(&["next", ORCH]).1["open"], id);
    w.ok(&["answer", &id.to_string(), "--from", &titled, "--body", "a"]);
    let wait = w.background(&["wait", &agent]);
    assert_eq!(wait.finish(), (0, "inbox: 1 new, top=answer\n".into()));
    assert_eq!(w.queue(&agent).len(), 1);
    let log = ["log", "--epic", &format!("{TITLE}/X")];
    assert_eq!(w.json(&log), w.json(&["log", "--epic", "b/X"]));
    assert_eq!(w.json(&["who"]).as_array().unwrap().len(), 3);

    // Вторая доска с тем же title: от её папки title — она, вне папки — отказ.
    w.kanband.show_boards(&[("b2", TITLE)]);
    w.ok(&["channel", "open", &channel]);
    assert_eq!(
        w.json(&["join", &titled, "--role", "orch"])["addr"],
        "orch:2/X"
    );
    w.kanband.show_boards(&[]);
    let (code, error) = w.fails(&["next", &titled]);
    assert_eq!(code, 2);
    let ambiguous = |hint: &str| format!("досок с title '{TITLE}' несколько, укажи {hint}");
    assert_eq!(error["error"], ambiguous("id: 1, 2"));
    assert_eq!(w.next(ORCH)["empty"], true);
    for second in ["orch:2/X", "orch:b2/X"] {
        assert_eq!(w.next(second)["empty"], true);
    }
    // Обе видны от cwd — тот же отказ.
    w.kanband.show_boards(&[("b", TITLE), ("b2", TITLE)]);
    let (code, error) = w.fails(&["next", &titled]);
    assert_eq!(
        (code, &error["error"]),
        (2, &Value::from(ambiguous("board_id: b, b2")))
    );
}

#[test]
fn a25_relay_starts_the_daemon() {
    let w = World::without_daemon();
    assert_eq!(w.spawned_daemons(), [] as [u32; 0]);
    w.open_x();
    let first = w.spawned_daemons();
    assert_eq!(first.len(), 1);
    let id = w.send(A1, "report", "r", &[]);
    assert_eq!(w.spawned_daemons(), first, "работающий демон не меняется");
    assert!(w.path("state/relayd/relay.db").is_file());

    w.kill_spawned();
    assert_eq!(w.next_id(ORCH), id, "новый демон — та же база");
    let second = w.spawned_daemons();
    assert_eq!(second.len(), 1);
    assert_ne!(second, first);
}
