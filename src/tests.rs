//! The whole plugin over in-memory pipes, with [`FakeMezon`] in place of Mezon.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, Lines, duplex};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use crate::error::{Code, Locale, PluginError};
use crate::fake::{Answer, Call, FakeConnector, FakeMezon};
use crate::mezon::{
    CHANNEL_TYPE_TEXT, CHANNEL_TYPE_THREAD, ChannelInfo, ClanInfo, Incoming, Outgoing, PortEvent,
    PortState,
};
use crate::plugin::{MANIFEST, serve};
use crate::protocol::{MAX_LINE, lock, read_line};
use crate::target::Destination;

const TOKEN: &str = "abcdefghijklmnop";
const BOT: i64 = 1_840_273_645_519_872_000;

struct Lazi {
    input: DuplexStream,
    output: Lines<BufReader<DuplexStream>>,
    /// Notifications read while waiting for an answer.
    pending: Vec<Value>,
    /// Every line the plugin wrote.
    raw: String,
    last_id: u64,
    mezon: Arc<FakeMezon>,
    server: JoinHandle<()>,
}

impl Lazi {
    fn start() -> Self {
        let mezon = FakeMezon::new();
        let (input, plugin_in) = duplex(1 << 16);
        let (plugin_out, output) = duplex(1 << 16);
        let connector = Arc::new(FakeConnector(mezon.clone()));
        let server = tokio::spawn(serve(BufReader::new(plugin_in), plugin_out, connector));
        Lazi {
            input,
            output: BufReader::new(output).lines(),
            pending: Vec::new(),
            raw: String::new(),
            last_id: 0,
            mezon,
            server,
        }
    }

    async fn write(&mut self, line: &str) {
        self.input
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("the plugin reads");
    }

    async fn read(&mut self) -> Value {
        let line = timeout(Duration::from_secs(60), self.output.next_line())
            .await
            .expect("a line in time")
            .expect("readable output")
            .expect("the plugin runs");
        self.raw.push_str(&line);
        let message: Value = serde_json::from_str(&line).expect("a JSON line");
        assert_eq!(message["jsonrpc"], "2.0");
        message
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.last_id += 1;
        let id = self.last_id;
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.write(&request.to_string()).await;
        loop {
            let message = self.read().await;
            if message["id"] == id {
                return message;
            }
            self.pending.push(message);
        }
    }

    async fn ok(&mut self, method: &str, params: Value) -> Value {
        let answer = self.call(method, params).await;
        assert!(answer.get("error").is_none(), "{answer}");
        answer["result"].clone()
    }

    /// `error.data` of a request that fails.
    async fn error(&mut self, method: &str, params: Value) -> Value {
        let answer = self.call(method, params).await;
        assert!(answer.get("result").is_none(), "{answer}");
        answer["error"]["data"].clone()
    }

    async fn notification(&mut self, method: &str) -> Value {
        let message = if self.pending.is_empty() {
            self.read().await
        } else {
            self.pending.remove(0)
        };
        assert_eq!(message["method"], method, "{message}");
        assert!(message.get("id").is_none());
        message["params"].clone()
    }

    async fn state(&mut self) -> Value {
        self.notification("channel.state").await
    }

    /// Starts the channel and brings it online.
    async fn online(&mut self, targets: Value) {
        self.ok("channel.connect", connect(targets)).await;
        assert_eq!(self.state().await["state"], "connecting");
        self.mezon.set_state(PortState::Connected);
        self.mezon.emit(PortEvent::Connected);
        assert_eq!(self.state().await["state"], "connected");
        self.until(|calls| calls.contains(&Call::ListDms)).await;
        sleep(Duration::from_millis(20)).await;
        self.mezon.clear_calls();
    }

    async fn until(&self, done: impl Fn(&[Call]) -> bool) {
        for _ in 0..500 {
            if done(&self.mezon.calls()) {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
        panic!("not in time: {:?}", self.mezon.calls());
    }
}

fn account(bot_id: &str, token: &str) -> Value {
    json!({ "values": { "botId": bot_id }, "secret": token })
}

fn connect(targets: Value) -> Value {
    json!({ "account": account(&BOT.to_string(), TOKEN), "targets": targets })
}

fn channel(clan_id: i64, channel_id: i64, thread: bool, public: bool) -> Destination {
    Destination::Channel {
        clan_id,
        channel_id,
        thread,
        public,
    }
}

fn dm(channel_id: i64) -> Destination {
    Destination::Dm { channel_id }
}

/// A direct message of user 42 in chat 11.
fn incoming() -> Incoming {
    Incoming {
        id: 77,
        channel_id: 11,
        clan_id: 0,
        sender_id: 42,
        sender_name: "Ann".into(),
        code: 0,
        text: Some("status".into()),
        topic_id: None,
        mode: 4,
        is_public: false,
        raw_content: r#"{"t":"status"}"#.into(),
    }
}

fn received(m: Incoming) -> PortEvent {
    PortEvent::Message(Box::new(m))
}

#[tokio::test]
async fn initialize_returns_the_manifest_and_the_fields() {
    let mut lazi = Lazi::start();
    let params = json!({ "protocol": 1, "laziVersion": "0.1.0", "locale": "en" });
    let result = lazi.ok("initialize", params).await;
    let manifest: Value = serde_json::from_str(MANIFEST).expect("plugin.json");
    assert_eq!(result["manifest"], manifest);
    assert_eq!(manifest["id"], "mezon");
    assert_eq!(manifest["version"], env!("CARGO_PKG_VERSION"));

    let fields = &result["fields"];
    assert_eq!(fields.as_array().map(Vec::len), Some(2));
    assert_eq!(fields[0]["id"], "botId");
    assert_eq!(fields[0]["type"], "text");
    assert_eq!(fields[0]["identity"], true);
    assert_eq!(
        fields[0]["help"],
        "Create a bot and install it in a clan, then copy its ID and token."
    );
    assert_eq!(fields[0]["link"]["label"], "Open Mezon Developer Portal");
    assert_eq!(
        fields[0]["link"]["url"],
        "https://mezon.ai/developers/applications"
    );
    assert_eq!(fields[1]["id"], "token");
    assert_eq!(fields[1]["type"], "secret");
    assert_eq!(fields[1]["identity"], false);

    let result = lazi.ok("initialize", json!({ "locale": "vi" })).await;
    assert_eq!(
        result["fields"][0]["link"]["label"],
        "Mở Mezon Developer Portal"
    );
    let error = lazi
        .error("account.check", json!({ "account": account("x", TOKEN) }))
        .await;
    assert_eq!(error["message"], "Nhập bot ID dạng số.");
}

#[tokio::test]
async fn a_wrong_bot_id_or_an_empty_token_never_reaches_mezon() {
    let mut lazi = Lazi::start();
    for bad in [
        "",
        "abc",
        "0",
        "-5",
        "9223372036854775808",
        "00000000000000000001",
    ] {
        let params = json!({ "account": account(bad, TOKEN) });
        let error = lazi.error("account.check", params).await;
        assert_eq!(error["code"], "MZN_BOT_ID_INVALID", "{bad}");
        assert_eq!(error["field"], "botId");
        assert_eq!(error["retryable"], false);
    }
    let error = lazi
        .error("account.check", json!({ "account": account("5", "  ") }))
        .await;
    assert_eq!(error["code"], "MZN_TOKEN_EMPTY");
    assert_eq!(error["field"], "token");
    assert!(lock(&lazi.mezon.built).is_empty());
}

#[tokio::test(start_paused = true)]
async fn account_check_authenticates_and_normalizes() {
    let mut lazi = Lazi::start();
    let params = json!({ "account": account(&format!(" {BOT} "), &format!(" {TOKEN}\n")) });
    let result = lazi.ok("account.check", params.clone()).await;
    assert_eq!(result, json!({ "values": { "botId": BOT.to_string() } }));
    assert_eq!(*lock(&lazi.mezon.built), [(BOT, TOKEN.to_string())]);
    assert_eq!(lazi.mezon.calls(), [Call::Authenticate]);

    lock(&lazi.mezon.authenticate).push_back(Answer::Fail(Code::AuthFailed.into()));
    let error = lazi.error("account.check", params.clone()).await;
    assert_eq!(error["code"], "MZN_AUTH_FAILED");

    lock(&lazi.mezon.authenticate).push_back(Answer::Hang);
    let start = Instant::now();
    let error = lazi.error("account.check", params).await;
    assert_eq!(error["code"], "MZN_TIMEOUT");
    assert_eq!(start.elapsed().as_secs(), 15);
}

#[tokio::test]
async fn every_connection_joins_the_targets_and_the_dm_channels() {
    let mut lazi = Lazi::start();
    *lock(&lazi.mezon.dms) = vec![11, 12, 13];
    // A failed join does not stop the next ones.
    *lock(&lazi.mezon.broken_channel) = Some(9);
    let targets = json!([{ "id": "7/9/thread/private" }, { "dm": "11" }, { "id": "broken" }]);
    lazi.ok("channel.connect", connect(targets)).await;
    assert_eq!(lazi.state().await["state"], "connecting");
    lazi.mezon.set_state(PortState::Connected);
    for _ in 0..2 {
        lazi.mezon.clear_calls();
        lazi.mezon.emit(PortEvent::Connected);
        lazi.until(|calls| calls.contains(&Call::Join(dm(13))))
            .await;
        let joins: Vec<Call> = lazi
            .mezon
            .calls()
            .into_iter()
            .filter(|c| *c != Call::Connect)
            .collect();
        assert_eq!(
            joins,
            [
                Call::JoinClan(7),
                Call::Join(channel(7, 9, true, false)),
                Call::Join(dm(11)),
                Call::ListDms,
                Call::Join(dm(12)),
                Call::Join(dm(13)),
            ]
        );
    }
}

#[tokio::test]
async fn at_most_100_dm_channels_are_joined() {
    let mut lazi = Lazi::start();
    *lock(&lazi.mezon.dms) = (1..=150).collect();
    lazi.ok("channel.connect", connect(json!([]))).await;
    lazi.mezon.emit(PortEvent::Connected);
    lazi.until(|calls| calls.contains(&Call::Join(dm(100))))
        .await;
    sleep(Duration::from_millis(20)).await;
    assert!(!lazi.mezon.calls().contains(&Call::Join(dm(101))));
}

#[tokio::test]
async fn states_are_reported_in_order() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_millis();
    lazi.mezon.set_state(PortState::Backoff);
    lazi.mezon.emit(PortEvent::Reconnecting {
        delay: Duration::from_secs(10),
    });
    let state = lazi.state().await;
    assert_eq!(state["state"], "reconnecting");
    assert_eq!(state["error"], Value::Null);
    let wait = u128::from(state["retryAt"].as_u64().expect("a time")) - before;
    assert!((10_000..12_000).contains(&wait), "{wait}");

    lazi.mezon.set_state(PortState::Connected);
    lazi.mezon.emit(PortEvent::Connected);
    let state = lazi.state().await;
    assert_eq!(
        state,
        json!({ "state": "connected", "retryAt": null, "error": null })
    );

    // Lost events: the state is read again.
    lazi.mezon.set_state(PortState::Backoff);
    lazi.mezon.emit(PortEvent::Lagged);
    let state = lazi.state().await;
    assert_eq!(
        state,
        json!({ "state": "reconnecting", "retryAt": null, "error": null })
    );

    // The lost event was the new connection: its joins still happen.
    sleep(Duration::from_millis(20)).await;
    lazi.mezon.clear_calls();
    lazi.mezon.set_state(PortState::Connected);
    lazi.mezon.emit(PortEvent::Lagged);
    assert_eq!(lazi.state().await["state"], "connected");
    lazi.until(|calls| calls.contains(&Call::ListDms)).await;
}

#[tokio::test]
async fn a_fatal_error_is_reported_and_the_next_connect_starts_again() {
    let mut lazi = Lazi::start();
    lock(&lazi.mezon.connect).push_back(Answer::Fail(Code::AuthFailed.into()));
    lazi.ok("channel.connect", connect(json!([]))).await;
    assert_eq!(lazi.state().await["state"], "connecting");
    let state = lazi.state().await;
    assert_eq!(state["state"], "failed");
    assert_eq!(state["error"]["code"], "MZN_AUTH_FAILED");
    assert_eq!(
        state["error"]["message"],
        "Mezon rejected the bot ID or token."
    );

    lazi.online(json!([])).await;
    assert_eq!(lock(&lazi.mezon.built).len(), 2);

    // Given up later: a second connect tells why.
    lock(&lazi.mezon.connect).push_back(Answer::Fail(Code::Server.into()));
    lazi.mezon.set_state(PortState::Closed);
    let state = lazi.state().await;
    assert_eq!(state["state"], "failed");
    assert_eq!(state["error"]["code"], "MZN_SERVER");
}

#[tokio::test]
async fn connect_again_replaces_the_targets_and_keeps_the_connection() {
    let mut lazi = Lazi::start();
    lazi.online(json!([{ "id": "7/9/channel/public" }])).await;
    let targets = json!([{ "id": "7/9/channel/public" }, { "id": "8/10/channel/private" }]);
    lazi.ok("channel.connect", connect(targets)).await;
    assert_eq!(lazi.state().await["state"], "connected");
    lazi.until(|calls| calls.len() == 2).await;
    assert_eq!(
        lazi.mezon.calls(),
        [Call::JoinClan(8), Call::Join(channel(8, 10, false, false)),]
    );
    assert_eq!(lock(&lazi.mezon.built).len(), 1);
}

#[tokio::test]
async fn only_new_messages_of_others_are_passed_on() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    for skipped in [
        Incoming {
            code: 1,
            ..incoming()
        },
        Incoming {
            code: 2,
            ..incoming()
        },
        Incoming {
            sender_id: BOT,
            ..incoming()
        },
        Incoming {
            text: None,
            ..incoming()
        },
    ] {
        lazi.mezon.emit(received(skipped));
    }
    lazi.mezon.emit(received(incoming()));
    let message = lazi.notification("channel.message").await;
    assert_eq!(message["id"], "77");
    assert_eq!(message["chatId"], "11");
    assert_eq!(message["direct"], true);
    assert_eq!(message["senderId"], "42");
    assert_eq!(message["senderName"], "Ann");
    assert_eq!(message["text"], "status");

    // A group chat and a clan channel are not direct.
    for (clan_id, mode) in [(0, 3), (7, 2), (7, 4)] {
        lazi.mezon.emit(received(Incoming {
            clan_id,
            mode,
            ..incoming()
        }));
        let message = lazi.notification("channel.message").await;
        assert_eq!(message["direct"], false, "{clan_id} {mode}");
    }
    // A missing or unknown mode does not make a direct message something else.
    for mode in [0, 99] {
        lazi.mezon.emit(received(Incoming { mode, ..incoming() }));
        let message = lazi.notification("channel.message").await;
        assert_eq!(message["direct"], true, "{mode}");
    }
}

#[tokio::test]
async fn a_reply_reference_works_after_a_restart_and_only_in_its_chat() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    lazi.mezon.emit(received(Incoming {
        topic_id: Some(5),
        ..incoming()
    }));
    let message = lazi.notification("channel.message").await;
    let reply_ref = message["replyRef"].clone();

    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    let mut params = json!({
        "target": { "dm": "11" },
        "replyRef": reply_ref,
        "text": "Paired with Lazi.",
        "boldEnd": 0,
    });
    assert_eq!(lazi.ok("channel.send", params.clone()).await, json!({}));
    let calls = lazi.mezon.calls();
    let [Call::Send(to, message)] = calls.as_slice() else {
        panic!("{calls:?}");
    };
    assert_eq!((*to, message.bold_end), (dm(11), 0));
    let reply = message.reply.as_ref().expect("a reply");
    assert_eq!((reply.message_id, reply.sender_id), (77, 42));
    assert_eq!((reply.channel_id, reply.topic_id), (11, Some(5)));
    assert_eq!(reply.raw_content, r#"{"t":"status"}"#);

    lazi.mezon.clear_calls();
    params["target"] = json!({ "dm": "12" });
    let error = lazi.error("channel.send", params.clone()).await;
    assert_eq!(error["code"], "MZN_BAD_RESPONSE");
    assert_eq!(error["retryable"], false);
    params["replyRef"] = json!("not a reference");
    let error = lazi.error("channel.send", params).await;
    assert_eq!(error["code"], "MZN_BAD_RESPONSE");
    assert!(lazi.mezon.calls().is_empty());
}

#[tokio::test]
async fn send_counts_bold_characters_and_reads_targets() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    let text = "Cần bạn · fix-login";
    for (bold, bytes) in [(7, "Cần bạn".len()), (0, 0), (999, text.len())] {
        lazi.mezon.clear_calls();
        let params = json!({
            "target": { "id": "7/9/channel/public" },
            "replyRef": null,
            "text": text,
            "boldEnd": bold,
        });
        lazi.ok("channel.send", params).await;
        assert_eq!(
            lazi.mezon.calls(),
            [Call::Send(
                channel(7, 9, false, true),
                Outgoing {
                    text: text.into(),
                    bold_end: bytes,
                    reply: None,
                }
            )]
        );
    }
    let params = json!({ "target": { "id": "7/9" }, "text": "x", "boldEnd": 0 });
    let error = lazi.error("channel.send", params).await;
    assert_eq!(error["code"], "MZN_CHANNEL_NOT_FOUND");
}

#[tokio::test(start_paused = true)]
async fn send_errors_carry_text_and_delay() {
    let mut lazi = Lazi::start();
    let params = json!({ "target": { "dm": "11" }, "text": "x", "boldEnd": 0 });
    let error = lazi.error("channel.send", params.clone()).await;
    assert_eq!(error["code"], "MZN_NOT_CONNECTED");
    assert_eq!(error["retryable"], true);

    lazi.online(json!([])).await;
    let limited = PluginError {
        retry_after: Some(Duration::from_millis(2500)),
        ..Code::RateLimited.into()
    };
    lock(&lazi.mezon.send).push_back(Answer::Fail(limited));
    let error = lazi.error("channel.send", params.clone()).await;
    assert_eq!(error["code"], "MZN_RATE_LIMITED");
    assert_eq!(error["retryAfterSecs"], 3);

    lock(&lazi.mezon.send).push_back(Answer::Fail(Code::Forbidden.into()));
    let error = lazi.error("channel.send", params.clone()).await;
    assert_eq!(
        error,
        json!({
            "code": "MZN_FORBIDDEN",
            "message": "The bot can't post in this channel.",
            "hint": "Install the bot in the clan, or add it to the private channel.",
            "field": null,
            "retryable": false,
            "retryAfterSecs": null,
        })
    );

    lock(&lazi.mezon.send).push_back(Answer::Hang);
    let start = Instant::now();
    let error = lazi.error("channel.send", params).await;
    assert_eq!(error["code"], "MZN_TIMEOUT");
    assert_eq!(start.elapsed().as_secs(), 10);
}

#[tokio::test]
async fn targets_list_clans_then_channels_with_their_threads() {
    let mut lazi = Lazi::start();
    let error = lazi
        .error("channel.targets", json!({ "group": null }))
        .await;
    assert_eq!(error["code"], "MZN_NOT_CONNECTED");
    lazi.online(json!([])).await;

    let clan = |id, name: &str| ClanInfo {
        id,
        name: name.into(),
    };
    *lock(&lazi.mezon.clans) = vec![clan(8, "beta"), clan(7, "Alpha")];
    let result = lazi.ok("channel.targets", json!({ "group": null })).await;
    assert_eq!(
        result,
        json!({ "groups": [{ "id": "7", "label": "Alpha" }, { "id": "8", "label": "beta" }] })
    );

    let info = |id, name: &str, channel_type, parent_id, is_private| ChannelInfo {
        id,
        name: name.into(),
        channel_type,
        parent_id,
        is_private,
    };
    *lock(&lazi.mezon.channels) = vec![
        info(1, "voice", 10, None, false),
        info(3, "b", CHANNEL_TYPE_TEXT, None, true),
        info(2, "a", CHANNEL_TYPE_TEXT, None, false),
        info(5, "y", CHANNEL_TYPE_THREAD, Some(99), false),
        info(4, "x", CHANNEL_TYPE_THREAD, Some(3), true),
    ];
    let result = lazi.ok("channel.targets", json!({ "group": "7" })).await;
    assert_eq!(
        result,
        json!({ "targets": [
            { "id": "7/2/channel/public", "label": "#a", "indent": false, "private": false },
            { "id": "7/3/channel/private", "label": "#b", "indent": false, "private": true },
            { "id": "7/4/thread/private", "label": "#b › x", "indent": true, "private": true },
            { "id": "7/5/thread/public", "label": "› y", "indent": true, "private": false },
        ] })
    );
    let error = lazi.error("channel.targets", json!({ "group": "x" })).await;
    assert_eq!(error["code"], "MZN_CHANNEL_NOT_FOUND");
}

#[tokio::test]
async fn requests_that_are_not_understood_get_a_json_rpc_error() {
    let mut lazi = Lazi::start();
    let answer = lazi.call("channel.dance", json!({})).await;
    assert_eq!(answer["error"]["code"], -32601);
    // The value that does not fit is not quoted.
    let params = json!({ "account": { "values": TOKEN, "secret": TOKEN } });
    let answer = lazi.call("account.check", params).await;
    assert_eq!(answer["error"]["code"], -32602);
    lazi.write("not json").await;
    let answer = lazi.read().await;
    assert_eq!(answer["error"]["code"], -32700);
    assert_eq!(answer["id"], Value::Null);
    lazi.write("[]").await;
    assert_eq!(lazi.read().await["error"]["code"], -32600);
    // Unknown fields are ignored, and so is a message without an id.
    lazi.write(r#"{"jsonrpc":"2.0","method":"initialize"}"#)
        .await;
    let params = json!({ "locale": "en", "later": { "a": 1 } });
    lazi.ok("initialize", params).await;
    assert!(lazi.pending.is_empty());
    assert!(!lazi.raw.contains(TOKEN));
}

#[tokio::test]
async fn a_line_over_the_limit_ends_the_input() {
    let mut buf = Vec::new();
    let mut fits = vec![b'x'; MAX_LINE];
    fits.extend(b"\nnext\n");
    let mut input = fits.as_slice();
    assert!(read_line(&mut input, &mut buf).await.expect("fits"));
    assert_eq!(buf.len(), MAX_LINE);
    assert!(read_line(&mut input, &mut buf).await.expect("fits"));
    assert_eq!(buf, b"next");
    assert!(!read_line(&mut input, &mut buf).await.expect("the end"));

    let long = vec![b'x'; MAX_LINE + 1];
    assert!(read_line(&mut long.as_slice(), &mut buf).await.is_err());
}

#[tokio::test]
async fn a_message_too_long_for_a_line_is_dropped() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    lazi.mezon.emit(received(Incoming {
        text: Some("x".repeat(MAX_LINE)),
        ..incoming()
    }));
    lazi.mezon.emit(received(Incoming {
        id: 78,
        ..incoming()
    }));
    assert_eq!(lazi.notification("channel.message").await["id"], "78");
}

#[tokio::test(start_paused = true)]
async fn closing_the_input_stops_the_plugin_within_two_seconds() {
    let mut lazi = Lazi::start();
    lazi.online(json!([])).await;
    lock(&lazi.mezon.shutdown).push_back(Answer::Hang);
    let mezon = lazi.mezon.clone();
    let start = Instant::now();
    drop(lazi.input);
    lazi.server.await.expect("a clean stop");
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(mezon.calls(), [Call::Shutdown]);
}

#[tokio::test]
async fn the_token_is_never_written() {
    let mut lazi = Lazi::start();
    lazi.ok("initialize", json!({ "locale": "en" })).await;
    lock(&lazi.mezon.authenticate).push_back(Answer::Fail(Code::AuthFailed.into()));
    let params = json!({ "account": account("5", TOKEN) });
    lazi.error("account.check", params.clone()).await;
    lazi.ok("account.check", params).await;
    lock(&lazi.mezon.connect).push_back(Answer::Fail(Code::AuthFailed.into()));
    lazi.ok("channel.connect", connect(json!([{ "id": TOKEN }])))
        .await;
    lazi.state().await;
    lazi.state().await;
    let params = json!({ "target": { "id": TOKEN }, "text": "x", "boldEnd": 0 });
    lazi.error("channel.send", params).await;
    assert!(!lazi.raw.contains(TOKEN));
}

#[test]
fn every_error_has_text_within_the_limits() {
    for code in Code::ALL {
        for locale in [Locale::En, Locale::Vi] {
            let (message, hint) = code.text(locale);
            assert!((1..=200).contains(&message.chars().count()), "{code:?}");
            assert!((1..=300).contains(&hint.chars().count()), "{code:?}");
        }
        assert_ne!(code.text(Locale::En), code.text(Locale::Vi));
        assert!(code.as_str().starts_with("MZN_"));
    }
    assert_eq!(Locale::parse("vi-VN"), Locale::Vi);
    assert_eq!(Locale::parse("fr"), Locale::En);
}
