//! The Mezon bot. The only file that uses `mezon_sdk`; the rest sees [`MezonPort`].

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use mezon_sdk::message::{
    ChannelType, MarkdownType, MessageTarget, OutgoingMessage, ReferenceBuilder, RichText,
    StreamMode,
};
use mezon_sdk::protocol::api::{ChannelDescription, ChannelMessage};
use mezon_sdk::rpc::ChannelQuery;
use mezon_sdk::structures::Message;
use mezon_sdk::{ChannelId, ClanId, ConnectionState, Event, MessageId, UserId};

use crate::error::{Code, PluginError};
use crate::protocol::Secret;
use crate::target::{Destination, ReplyRef};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type PortResult<T> = Result<T, PluginError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortState {
    Connecting,
    Connected,
    Backoff,
    Closed,
}

/// `code` of a new chat message; edits and deletions have others.
pub const CODE_CHAT: i32 = 0;

/// A received message. Every field but `text` and `raw_content` comes from the envelope, not from
/// the content the sender wrote. Not verified: that the gateway overwrites `clan_id`,
/// `channel_id`, `sender_id` and `mode` instead of passing on what the sender's client sent.
/// Check it with a real bot before a release (README, "Not verified").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Incoming {
    pub id: i64,
    pub channel_id: i64,
    pub clan_id: i64,
    pub sender_id: i64,
    /// Clan nick, else display name, else username.
    pub sender_name: String,
    pub code: i32,
    /// `None` when the content cannot be read.
    pub text: Option<String>,
    pub topic_id: Option<i64>,
    pub mode: i32,
    pub is_public: bool,
    pub raw_content: String,
}

impl Incoming {
    pub fn direct(&self) -> bool {
        is_direct(self.clan_id, self.mode)
    }
}

/// A direct message has no clan. Neither has a group chat, so its mode is refused; any other
/// mode, also a missing or unknown one, does not matter.
fn is_direct(clan_id: i64, mode: i32) -> bool {
    clan_id == 0 && mode != StreamMode::Group.as_i32()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PortEvent {
    Connected,
    Reconnecting { delay: Duration },
    Lagged,
    Message(Box<Incoming>),
}

pub trait EventStream: Send {
    /// `None` once the client is gone.
    fn next(&mut self) -> BoxFuture<'_, Option<PortEvent>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClanInfo {
    pub id: i64,
    pub name: String,
}

/// `ChannelDescription.type` values that can be a target.
pub const CHANNEL_TYPE_TEXT: i32 = 1;
pub const CHANNEL_TYPE_THREAD: i32 = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelInfo {
    pub id: i64,
    pub name: String,
    pub channel_type: i32,
    pub parent_id: Option<i64>,
    pub is_private: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outgoing {
    pub text: String,
    /// Byte offset: `text[..bold_end]` is bold.
    pub bold_end: usize,
    /// The message to answer, in its own channel.
    pub reply: Option<ReplyRef>,
}

/// One bot client. Callers set their own deadlines.
pub trait MezonPort: Send + Sync {
    /// Checks the bot ID and token; the session must belong to the bot.
    fn authenticate(&self) -> BoxFuture<'_, PortResult<()>>;
    /// Returns once connected, or with the error that ended the client. It reconnects by itself.
    fn connect(&self) -> BoxFuture<'_, PortResult<()>>;
    fn state(&self) -> PortState;
    /// Waits until the client has given up.
    fn closed(&self) -> BoxFuture<'_, ()>;
    /// A new event stream; earlier events are not replayed.
    fn events(&self) -> Box<dyn EventStream>;
    fn join_clan(&self, clan_id: i64) -> BoxFuture<'_, PortResult<()>>;
    fn join(&self, destination: Destination) -> BoxFuture<'_, PortResult<()>>;
    fn list_dm_channels(&self) -> BoxFuture<'_, PortResult<Vec<i64>>>;
    fn list_clans(&self) -> BoxFuture<'_, PortResult<Vec<ClanInfo>>>;
    fn list_channels(&self, clan_id: i64) -> BoxFuture<'_, PortResult<Vec<ChannelInfo>>>;
    fn send(&self, destination: Destination, message: Outgoing) -> BoxFuture<'_, PortResult<()>>;
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

/// Builds a client for a bot, without any I/O.
pub trait MezonConnector: Send + Sync {
    fn client(&self, bot_id: i64, token: &Secret) -> PortResult<Arc<dyn MezonPort>>;
}

/// Checking an account, or anything else: the same SDK error means another thing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Check,
    Other,
}

/// Maps by variant, not by `Error::kind()`, which takes a 403 for a wrong token.
fn map_error(e: &mezon_sdk::Error, phase: Phase) -> PluginError {
    use mezon_sdk::Error as E;
    let check = phase == Phase::Check;
    let code = match e {
        E::Auth(_) | E::Http { status: 401, .. } => Code::AuthFailed,
        E::Http { status: 403, .. } if check => Code::AuthFailed,
        E::Http { status: 403, .. } => Code::Forbidden,
        E::Http { status: 404, .. } => Code::ChannelNotFound,
        E::Http { status: 429, .. } | E::RateLimited { .. } => Code::RateLimited,
        E::Http {
            status: 400..=499, ..
        } => Code::Rejected,
        E::InvalidInput(_) if check => Code::BotIdInvalid,
        E::InvalidInput(_) => Code::Rejected,
        // HTTP and gRPC numbers.
        E::Server { code, .. } => match code {
            401 | 16 => Code::AuthFailed,
            403 | 7 => Code::Forbidden,
            404 | 5 => Code::ChannelNotFound,
            429 | 10 | 8 => Code::RateLimited,
            400 | 3 => Code::Rejected,
            _ => Code::Server,
        },
        E::Network { .. } | E::Disconnected => Code::Network,
        E::Timeout(_) => Code::Timeout,
        E::Protocol(_) => Code::BadResponse,
        E::Closed => Code::NotConnected,
        _ => Code::Server,
    };
    PluginError {
        retry_after: match e {
            E::RateLimited { retry_after } => *retry_after,
            _ => None,
        },
        ..code.into()
    }
}

fn other(e: mezon_sdk::Error) -> PluginError {
    map_error(&e, Phase::Other)
}

pub struct SdkConnector;

impl MezonConnector for SdkConnector {
    fn client(&self, bot_id: i64, token: &Secret) -> PortResult<Arc<dyn MezonPort>> {
        let config = mezon_sdk::Config::builder()
            .client_id(bot_id)
            .api_key(token.expose().to_string())
            .user_agent(concat!("lazi-plugin-mezon/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| map_error(&e, Phase::Check))?;
        let client = mezon_sdk::Client::new(config).map_err(other)?;
        Ok(Arc::new(SdkPort { client, bot_id }))
    }
}

struct SdkPort {
    client: mezon_sdk::Client,
    bot_id: i64,
}

fn incoming(raw: Arc<ChannelMessage>) -> Incoming {
    let m = Message::from(raw);
    Incoming {
        id: m.id().get(),
        channel_id: m.channel_id().get(),
        clan_id: m.clan_id().get(),
        sender_id: m.sender_id().get(),
        sender_name: m.sender().name().to_string(),
        code: m.code().0,
        text: m.content().ok().map(|c| c.text.unwrap_or_default()),
        topic_id: m.topic_id().map(MessageId::get),
        mode: m.mode(),
        is_public: m.is_public(),
        raw_content: m.raw().content.clone(),
    }
}

fn channel_info(d: ChannelDescription) -> ChannelInfo {
    ChannelInfo {
        id: d.channel_id,
        name: d.channel_label,
        channel_type: d.r#type,
        parent_id: (d.parent_id != 0).then_some(d.parent_id),
        is_private: d.channel_private != 0,
    }
}

/// The SDK's `(clan, channel, type, is_public)` of a destination.
fn channel_of(d: Destination) -> (ClanId, ChannelId, ChannelType, bool) {
    match d {
        Destination::Dm { channel_id } => {
            (ClanId(0), ChannelId(channel_id), ChannelType::Dm, false)
        }
        Destination::Channel {
            clan_id,
            channel_id,
            thread,
            public,
        } => {
            let kind = if thread {
                ChannelType::Thread
            } else {
                ChannelType::Channel
            };
            (ClanId(clan_id), ChannelId(channel_id), kind, public)
        }
    }
}

fn sdk_target(d: Destination, reply: Option<&ReplyRef>) -> PortResult<MessageTarget> {
    if let Some(r) = reply {
        let mode = if is_direct(r.clan_id, r.mode) {
            StreamMode::Dm
        } else {
            // Sending again cannot make an unknown mode known.
            StreamMode::from_i32(r.mode).ok_or_else(|| PluginError::permanent(Code::BadResponse))?
        };
        return Ok(MessageTarget::new(
            ClanId(r.clan_id),
            ChannelId(r.channel_id),
            mode,
            r.is_public,
        ));
    }
    match d {
        Destination::Dm { channel_id } => Ok(MessageTarget::dm(ChannelId(channel_id))),
        Destination::Channel { .. } => {
            let (clan, channel, kind, public) = channel_of(d);
            MessageTarget::from_channel_type(clan, channel, kind, public).map_err(other)
        }
    }
}

fn sdk_message(m: &Outgoing) -> Result<OutgoingMessage, mezon_sdk::Error> {
    let mut rich = RichText::new(m.text.as_str());
    let bold = m.text.get(..m.bold_end).unwrap_or_default();
    if !bold.is_empty() {
        // The SDK refuses a range that ends inside a word; the text matters more than its style.
        let _ = rich.markdown(MarkdownType::Bold, bold);
    }
    let mut message = OutgoingMessage::from(rich);
    if let Some(r) = &m.reply {
        let reference = ReferenceBuilder::reply_to(MessageId(r.message_id), UserId(r.sender_id))
            .raw_content(r.raw_content.clone())
            .username(r.sender_name.clone())
            .build()?;
        message = message.reference(reference);
        if let Some(topic) = r.topic_id {
            message = message.topic(MessageId(topic));
        }
    }
    Ok(message)
}

struct SdkEvents(mezon_sdk::Events);

impl EventStream for SdkEvents {
    fn next(&mut self) -> BoxFuture<'_, Option<PortEvent>> {
        Box::pin(async move {
            loop {
                let event = match self.0.next().await? {
                    Event::Connected { .. } => PortEvent::Connected,
                    Event::Reconnecting { delay, .. } => PortEvent::Reconnecting { delay },
                    Event::Lagged { .. } => PortEvent::Lagged,
                    Event::ChannelMessage(raw) => PortEvent::Message(Box::new(incoming(raw))),
                    _ => continue,
                };
                return Some(event);
            }
        })
    }
}

impl MezonPort for SdkPort {
    fn authenticate(&self) -> BoxFuture<'_, PortResult<()>> {
        Box::pin(async move {
            let session = self
                .client
                .authenticate()
                .await
                .map_err(|e| map_error(&e, Phase::Check))?;
            if session.user_id.get() != self.bot_id {
                return Err(Code::AuthFailed.into());
            }
            Ok(())
        })
    }

    fn connect(&self) -> BoxFuture<'_, PortResult<()>> {
        Box::pin(async move { self.client.connect().await.map_err(other) })
    }

    fn state(&self) -> PortState {
        match *self.client.connection_state().borrow() {
            ConnectionState::Idle | ConnectionState::Connecting => PortState::Connecting,
            ConnectionState::Connected => PortState::Connected,
            ConnectionState::Backoff { .. } => PortState::Backoff,
            _ => PortState::Closed,
        }
    }

    fn closed(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.client.connection_state();
            while *state.borrow_and_update() != ConnectionState::Closed {
                if state.changed().await.is_err() {
                    return;
                }
            }
        })
    }

    fn events(&self) -> Box<dyn EventStream> {
        Box::new(SdkEvents(self.client.events()))
    }

    fn join_clan(&self, clan_id: i64) -> BoxFuture<'_, PortResult<()>> {
        Box::pin(async move { self.client.join_clan(ClanId(clan_id)).await.map_err(other) })
    }

    fn join(&self, destination: Destination) -> BoxFuture<'_, PortResult<()>> {
        Box::pin(async move {
            let (clan, channel, kind, public) = channel_of(destination);
            self.client
                .join_channel(clan, channel, kind, public)
                .await
                .map_err(other)
        })
    }

    fn list_dm_channels(&self) -> BoxFuture<'_, PortResult<Vec<i64>>> {
        Box::pin(async move {
            let list = self
                .client
                .list_channels(ChannelQuery::dms())
                .await
                .map_err(other)?;
            Ok(list.into_iter().map(|c| c.channel_id).collect())
        })
    }

    fn list_clans(&self) -> BoxFuture<'_, PortResult<Vec<ClanInfo>>> {
        Box::pin(async move {
            let list = self.client.list_clans().await.map_err(other)?;
            Ok(list
                .into_iter()
                .map(|c| ClanInfo {
                    id: c.clan_id,
                    name: c.clan_name,
                })
                .collect())
        })
    }

    fn list_channels(&self, clan_id: i64) -> BoxFuture<'_, PortResult<Vec<ChannelInfo>>> {
        Box::pin(async move {
            let list = self
                .client
                .list_channels(ChannelQuery::clan(ClanId(clan_id)))
                .await
                .map_err(other)?;
            Ok(list.into_iter().map(channel_info).collect())
        })
    }

    fn send(&self, destination: Destination, message: Outgoing) -> BoxFuture<'_, PortResult<()>> {
        Box::pin(async move {
            let target = sdk_target(destination, message.reply.as_ref())?;
            let message = sdk_message(&message).map_err(other)?;
            self.client
                .send_message(&target, &message)
                .await
                .map_err(other)?;
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.client.shutdown().await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Locale;

    fn http(status: u16) -> mezon_sdk::Error {
        mezon_sdk::Error::Http {
            status,
            body_snippet: String::new(),
        }
    }

    #[test]
    fn sdk_errors_map_to_codes() {
        use mezon_sdk::Error as E;
        let code = |e: E| map_error(&e, Phase::Other).code;
        assert_eq!(code(E::Auth("x".into())), Code::AuthFailed);
        for (status, want) in [
            (401, Code::AuthFailed),
            (403, Code::Forbidden),
            (404, Code::ChannelNotFound),
            (429, Code::RateLimited),
            (400, Code::Rejected),
            (418, Code::Rejected),
            (500, Code::Server),
            (503, Code::Server),
        ] {
            assert_eq!(code(http(status)), want, "http {status}");
        }
        for (number, want) in [
            (401, Code::AuthFailed),
            (16, Code::AuthFailed),
            (403, Code::Forbidden),
            (7, Code::Forbidden),
            (404, Code::ChannelNotFound),
            (5, Code::ChannelNotFound),
            (429, Code::RateLimited),
            (10, Code::RateLimited),
            (8, Code::RateLimited),
            (400, Code::Rejected),
            (3, Code::Rejected),
            (13, Code::Server),
            (500, Code::Server),
        ] {
            let e = E::Server {
                code: number,
                message: String::new(),
            };
            assert_eq!(code(e), want, "server code {number}");
        }
        let network = E::Network {
            context: "connect",
            source: Box::new(std::io::Error::other("reset")),
        };
        assert_eq!(code(network), Code::Network);
        assert_eq!(code(E::Disconnected), Code::Network);
        assert_eq!(code(E::Timeout(Duration::from_secs(7))), Code::Timeout);
        assert_eq!(code(E::Protocol("bad".into())), Code::BadResponse);
        assert_eq!(code(E::Closed), Code::NotConnected);
        assert_eq!(code(E::Token("x".into())), Code::Server);
        assert_eq!(code(E::InvalidInput("x".into())), Code::Rejected);

        assert_eq!(map_error(&http(403), Phase::Check).code, Code::AuthFailed);
        let invalid = map_error(&E::InvalidInput("x".into()), Phase::Check);
        assert_eq!(
            (invalid.code, invalid.field),
            (Code::BotIdInvalid, Some("botId"))
        );
        let limited = E::RateLimited {
            retry_after: Some(Duration::from_secs(3)),
        };
        let limited = map_error(&limited, Phase::Other);
        assert_eq!(limited.retry_after, Some(Duration::from_secs(3)));
        assert!(limited.retryable);
    }

    /// Every variant that carries free text, with the token in it.
    #[test]
    fn a_token_in_an_sdk_error_is_not_passed_on() {
        use mezon_sdk::Error as E;
        const TOKEN: &str = "abcdefghijklmnop";
        let errors = [
            E::InvalidInput(TOKEN.into()),
            E::Auth(TOKEN.into()),
            E::Http {
                status: 400,
                body_snippet: TOKEN.into(),
            },
            E::Http {
                status: 500,
                body_snippet: TOKEN.into(),
            },
            E::Network {
                context: TOKEN,
                source: Box::new(std::io::Error::other(TOKEN)),
            },
            E::Server {
                code: 13,
                message: TOKEN.into(),
            },
            E::Protocol(TOKEN.into()),
            E::Token(TOKEN.into()),
        ];
        for e in &errors {
            assert!(format!("{e:?}").contains(TOKEN));
            for phase in [Phase::Check, Phase::Other] {
                for locale in [Locale::En, Locale::Vi] {
                    let data = map_error(e, phase).data(locale).to_string();
                    assert!(!data.contains(TOKEN), "{data}");
                }
            }
        }
    }

    fn reply(mode: i32) -> ReplyRef {
        ReplyRef {
            clan_id: 0,
            channel_id: 11,
            message_id: 77,
            sender_id: 42,
            sender_name: "Ann".into(),
            topic_id: Some(5),
            mode,
            is_public: false,
            raw_content: r#"{"t":"hi"}"#.into(),
        }
    }

    #[test]
    fn a_reply_has_its_reference_topic_and_bold_prefix() {
        let message = Outgoing {
            text: "Needs you · fix-login (web-app)".into(),
            bold_end: "Needs you".len(),
            reply: Some(reply(4)),
        };
        let send = sdk_message(&message)
            .expect("valid message")
            .to_send(&MessageTarget::dm(ChannelId(11)))
            .expect("valid send");
        let content: serde_json::Value = serde_json::from_str(&send.content).expect("content JSON");
        assert_eq!(content["t"], "Needs you · fix-login (web-app)");
        assert_eq!(content["mk"][0]["type"], "b");
        assert_eq!(content["mk"][0]["s"], 0);
        assert_eq!(content["mk"][0]["e"], 9);
        assert_eq!(send.topic_id, 5);
        assert_eq!(send.references.len(), 1);
        assert_eq!(send.references[0].message_ref_id, 77);
        assert_eq!(send.references[0].message_sender_id, 42);
    }

    #[test]
    fn destinations_become_sdk_targets() {
        let thread = Destination::Channel {
            clan_id: 7,
            channel_id: 9,
            thread: true,
            public: false,
        };
        let target = sdk_target(thread, None).expect("thread");
        assert_eq!(target.mode, StreamMode::Thread);
        let dm = Destination::Dm { channel_id: 11 };
        let target = sdk_target(dm, None).expect("dm");
        assert_eq!((target.clan_id.get(), target.mode), (0, StreamMode::Dm));
        let target = sdk_target(dm, Some(&reply(4))).expect("reply");
        assert_eq!((target.channel_id.get(), target.mode), (11, StreamMode::Dm));
        // A direct message is answered whatever its mode says; a group keeps its own.
        for (mode, want) in [
            (0, StreamMode::Dm),
            (99, StreamMode::Dm),
            (3, StreamMode::Group),
        ] {
            let target = sdk_target(dm, Some(&reply(mode))).expect("reply");
            assert_eq!(target.mode, want, "{mode}");
        }
        // In a clan an unknown mode is not worth another try.
        let in_clan = ReplyRef {
            clan_id: 7,
            ..reply(99)
        };
        let error = sdk_target(thread, Some(&in_clan)).expect_err("unknown mode");
        assert_eq!(error, PluginError::permanent(Code::BadResponse));
    }

    #[test]
    fn a_message_is_read_from_its_envelope() {
        let raw = ChannelMessage {
            message_id: 77,
            channel_id: 11,
            sender_id: 42,
            username: "ann".into(),
            display_name: "Ann".into(),
            mode: 4,
            // The content is the sender's: ids in it mean nothing.
            content: r#"{"t":"hi","sender_id":1,"clan_id":7}"#.into(),
            ..Default::default()
        };
        let m = incoming(Arc::new(raw.clone()));
        assert_eq!((m.id, m.channel_id, m.sender_id), (77, 11, 42));
        assert_eq!((m.clan_id, m.sender_name.as_str()), (0, "Ann"));
        assert_eq!((m.text.as_deref(), m.code), (Some("hi"), CODE_CHAT));
        assert!(m.direct());

        let group = ChannelMessage {
            mode: 3,
            ..raw.clone()
        };
        assert!(!incoming(Arc::new(group)).direct());
        for mode in [0, 99] {
            let odd = ChannelMessage {
                mode,
                ..raw.clone()
            };
            assert!(incoming(Arc::new(odd)).direct(), "{mode}");
        }
        let clan = ChannelMessage {
            clan_id: 7,
            mode: 2,
            ..raw.clone()
        };
        assert!(!incoming(Arc::new(clan)).direct());
        let broken = ChannelMessage {
            content: "x".into(),
            ..raw
        };
        assert_eq!(incoming(Arc::new(broken)).text, None);
    }
}
