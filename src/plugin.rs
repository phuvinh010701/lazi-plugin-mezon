//! The methods of the plugin protocol.

use std::cmp::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncWrite};
use tokio::time::timeout;

use crate::channel::Channel;
use crate::error::{Code, Locale, PluginError};
use crate::mezon::{
    CHANNEL_TYPE_TEXT, CHANNEL_TYPE_THREAD, ChannelInfo, MezonConnector, MezonPort, Outgoing,
    PortResult, PortState,
};
use crate::protocol::{
    Account, CheckParams, ConnectParams, INVALID_PARAMS, INVALID_REQUEST, InitializeParams,
    METHOD_NOT_FOUND, Out, PARSE_ERROR, SendParams, TargetsParams, lock, read_line, write_lines,
};
use crate::target::{Destination, ReplyRef, parse_id, target_id};

pub const MANIFEST: &str = include_str!("../plugin.json");

pub const FIELD_BOT_ID: &str = "botId";
pub const FIELD_TOKEN: &str = "token";

/// Shorter than the deadlines of Lazi (30, 30 and 20 seconds).
const CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Lazi kills the plugin 2 seconds after it closed stdin.
const STOP_TIMEOUT: Duration = Duration::from_millis(1500);

/// Why a request has no result.
enum Fail {
    Rpc(i32),
    Plugin(PluginError),
}

impl From<PluginError> for Fail {
    fn from(e: PluginError) -> Self {
        Fail::Plugin(e)
    }
}

impl From<Code> for Fail {
    fn from(code: Code) -> Self {
        Fail::Plugin(code.into())
    }
}

type Reply = Result<Value, Fail>;

struct Plugin {
    connector: Arc<dyn MezonConnector>,
    out: Out,
    locale: Mutex<Locale>,
    channel: Mutex<Option<Arc<Channel>>>,
}

/// Runs until the input ends or the output fails.
pub async fn serve<R, W>(mut input: R, output: W, connector: Arc<dyn MezonConnector>)
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (out, lines) = Out::new();
    let writer = tokio::spawn(write_lines(output, lines));
    let plugin = Arc::new(Plugin {
        connector,
        out,
        locale: Mutex::default(),
        channel: Mutex::default(),
    });
    let requests = async {
        let mut line = Vec::new();
        while read_line(&mut input, &mut line).await.unwrap_or(false) {
            plugin.handle(&line).await;
        }
    };
    tokio::select! {
        () = requests => {}
        _ = writer => {}
    }
    let channel = lock(&plugin.channel).take();
    if let Some(channel) = channel {
        channel.stop();
        let _ = timeout(STOP_TIMEOUT, channel.port.shutdown()).await;
    }
}

impl Plugin {
    fn locale(&self) -> Locale {
        *lock(&self.locale)
    }

    async fn handle(self: &Arc<Self>, line: &[u8]) {
        let Ok(message) = serde_json::from_slice::<Value>(line) else {
            return self.out.rpc_error(Value::Null, PARSE_ERROR).await;
        };
        let Value::Object(mut message) = message else {
            return self.out.rpc_error(Value::Null, INVALID_REQUEST).await;
        };
        // Lazi sends no notifications; without an id there is nothing to answer.
        let Some(id) = message.remove("id") else {
            return;
        };
        let Some(Value::String(method)) = message.remove("method") else {
            return self.out.rpc_error(id, INVALID_REQUEST).await;
        };
        let params = message.remove("params").unwrap_or_else(|| json!({}));
        let plugin = self.clone();
        // These two change what later requests see, so they run in order. They never wait.
        let in_order = matches!(method.as_str(), "initialize" | "channel.connect");
        let answer = async move {
            let reply = plugin.call(&method, params).await;
            let locale = plugin.locale();
            match reply {
                Ok(result) => plugin.out.result(id, result, locale).await,
                Err(Fail::Rpc(code)) => plugin.out.rpc_error(id, code).await,
                Err(Fail::Plugin(e)) => plugin.out.plugin_error(id, &e, locale).await,
            }
        };
        if in_order {
            answer.await;
        } else {
            tokio::spawn(answer);
        }
    }

    async fn call(&self, method: &str, params: Value) -> Reply {
        match method {
            "initialize" => self.initialize(parse(params)?),
            "account.check" => self.check(parse(params)?).await,
            "channel.connect" => self.connect(parse(params)?),
            "channel.targets" => self.targets(parse(params)?).await,
            "channel.send" => self.send(parse(params)?).await,
            _ => Err(Fail::Rpc(METHOD_NOT_FOUND)),
        }
    }

    fn initialize(&self, p: InitializeParams) -> Reply {
        let locale = Locale::parse(&p.locale);
        *lock(&self.locale) = locale;
        // A test reads the same text, so it always parses.
        let manifest: Value = serde_json::from_str(MANIFEST).unwrap_or_default();
        Ok(json!({ "manifest": manifest, "fields": fields(locale) }))
    }

    async fn check(&self, p: CheckParams) -> Reply {
        let bot_id = credentials(&p.account)?;
        let client = self.connector.client(bot_id, &p.account.secret)?;
        within(CHECK_TIMEOUT, client.authenticate()).await?;
        Ok(json!({ "values": { FIELD_BOT_ID: bot_id.to_string() } }))
    }

    /// Lazi stops the process when the account changes, so a live channel keeps its client.
    fn connect(&self, p: ConnectParams) -> Reply {
        let bot_id = credentials(&p.account)?;
        // A target that cannot be read is reported when something is sent to it.
        let targets = p
            .targets
            .iter()
            .filter_map(Destination::from_target)
            .collect();
        let mut slot = lock(&self.channel);
        match slot.as_ref().filter(|c| !c.failed()) {
            Some(channel) => channel.set_targets(targets),
            None => {
                let port = self.connector.client(bot_id, &p.account.secret)?;
                let (out, locale) = (self.out.clone(), self.locale());
                *slot = Some(Channel::start(port, bot_id, out, locale, targets));
            }
        }
        Ok(json!({}))
    }

    fn connected(&self) -> PortResult<Arc<dyn MezonPort>> {
        lock(&self.channel)
            .as_ref()
            .map(|c| c.port.clone())
            .filter(|p| p.state() == PortState::Connected)
            .ok_or_else(|| Code::NotConnected.into())
    }

    async fn targets(&self, p: TargetsParams) -> Reply {
        let Some(group) = p.group else {
            let port = self.connected()?;
            let mut clans = within(REQUEST_TIMEOUT, port.list_clans()).await?;
            clans.sort_by(|a, b| by_name(&a.name, &b.name));
            let groups: Vec<Value> = clans
                .into_iter()
                .map(|c| json!({ "id": c.id.to_string(), "label": c.name }))
                .collect();
            return Ok(json!({ "groups": groups }));
        };
        let clan_id = parse_id(&group).ok_or(Code::ChannelNotFound)?;
        let port = self.connected()?;
        let channels = within(REQUEST_TIMEOUT, port.list_channels(clan_id)).await?;
        Ok(json!({ "targets": target_list(clan_id, &channels) }))
    }

    async fn send(&self, p: SendParams) -> Reply {
        let destination = Destination::from_target(&p.target).ok_or(Code::ChannelNotFound)?;
        let reply = match p.reply_ref {
            None => None,
            // A reply never leaves the chat Lazi asked for.
            Some(r) => Some(
                ReplyRef::decode(&r)
                    .filter(|r| r.channel_id == destination.channel_id())
                    .ok_or_else(|| PluginError::permanent(Code::BadResponse))?,
            ),
        };
        let bold_end = p
            .text
            .char_indices()
            .nth(p.bold_end)
            .map_or(p.text.len(), |(i, _)| i);
        let message = Outgoing {
            text: p.text,
            bold_end,
            reply,
        };
        let port = self.connected()?;
        within(REQUEST_TIMEOUT, port.send(destination, message)).await?;
        Ok(json!({}))
    }
}

/// The error of `serde` may quote a value, so it is not passed on.
fn parse<T: DeserializeOwned>(params: Value) -> Result<T, Fail> {
    serde_json::from_value(params).map_err(|_| Fail::Rpc(INVALID_PARAMS))
}

async fn within<T>(limit: Duration, call: impl Future<Output = PortResult<T>>) -> PortResult<T> {
    timeout(limit, call)
        .await
        .unwrap_or_else(|_| Err(Code::Timeout.into()))
}

/// The bot ID of an account that has both values.
fn credentials(account: &Account) -> PortResult<i64> {
    let bot_id = account.values.get(FIELD_BOT_ID).map_or("", |v| v.trim());
    let bot_id = parse_id(bot_id)
        .filter(|_| bot_id.len() <= 19)
        .ok_or(Code::BotIdInvalid)?;
    if account.secret.expose().is_empty() {
        return Err(Code::TokenEmpty.into());
    }
    Ok(bot_id)
}

fn fields(locale: Locale) -> Value {
    let (help, portal) = match locale {
        Locale::En => (
            "Create a bot and install it in a clan, then copy its ID and token.",
            "Open Mezon Developer Portal",
        ),
        Locale::Vi => (
            "Tạo bot và cài vào một clan, rồi chép ID và token của bot.",
            "Mở Mezon Developer Portal",
        ),
    };
    json!([
        {
            "id": FIELD_BOT_ID,
            "type": "text",
            "label": "Bot ID",
            "identity": true,
            "placeholder": "1840273645519872000",
            "help": help,
            "link": { "label": portal, "url": "https://mezon.ai/developers/applications" },
        },
        { "id": FIELD_TOKEN, "type": "secret", "label": "Bot token", "identity": false },
    ])
}

fn by_name(a: &str, b: &str) -> Ordering {
    a.to_lowercase()
        .cmp(&b.to_lowercase())
        .then_with(|| a.cmp(b))
}

/// Text channels by name, each followed by its threads; then threads whose parent is not listed.
fn target_list(clan_id: i64, list: &[ChannelInfo]) -> Vec<Value> {
    let of_type = |kind: i32| {
        let mut found: Vec<&ChannelInfo> = list.iter().filter(|c| c.channel_type == kind).collect();
        found.sort_by(|a, b| by_name(&a.name, &b.name).then_with(|| a.id.cmp(&b.id)));
        found
    };
    let channels = of_type(CHANNEL_TYPE_TEXT);
    let threads = of_type(CHANNEL_TYPE_THREAD);
    let option = |c: &ChannelInfo, thread: bool, label: String| {
        json!({
            "id": target_id(clan_id, c.id, thread, !c.is_private),
            "label": label,
            "indent": thread,
            "private": c.is_private,
        })
    };
    let mut out = Vec::with_capacity(channels.len() + threads.len());
    for c in &channels {
        out.push(option(c, false, format!("#{}", c.name)));
        for t in threads.iter().filter(|t| t.parent_id == Some(c.id)) {
            out.push(option(t, true, format!("#{} › {}", c.name, t.name)));
        }
    }
    for t in &threads {
        if !channels.iter().any(|c| t.parent_id == Some(c.id)) {
            out.push(option(t, true, format!("› {}", t.name)));
        }
    }
    out
}
