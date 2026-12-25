//! The running channel: connection states, joins and received messages.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use crate::error::{Code, Locale, PluginError};
use crate::mezon::{CODE_CHAT, EventStream, Incoming, MezonPort, PortEvent, PortState};
use crate::protocol::{Out, lock};
use crate::target::{Destination, ReplyRef};

/// DM channels joined after each connection.
const DM_JOIN_LIMIT: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
enum State {
    Connecting,
    Connected,
    /// The time of the next try, in Unix milliseconds, when it is known.
    Reconnecting(Option<u64>),
    Failed(PluginError),
}

pub struct Channel {
    pub port: Arc<dyn MezonPort>,
    bot_id: i64,
    out: Out,
    locale: Locale,
    targets: Mutex<Vec<Destination>>,
    /// `channel.connect` was called again.
    called_again: Notify,
    failed: AtomicBool,
    driver: Mutex<Option<AbortHandle>>,
}

impl Channel {
    pub fn start(
        port: Arc<dyn MezonPort>,
        bot_id: i64,
        out: Out,
        locale: Locale,
        targets: Vec<Destination>,
    ) -> Arc<Self> {
        // Before connecting, so that no event is missed.
        let events = port.events();
        let channel = Arc::new(Channel {
            port,
            bot_id,
            out,
            locale,
            targets: Mutex::new(targets),
            called_again: Notify::new(),
            failed: AtomicBool::new(false),
            driver: Mutex::default(),
        });
        let driver = tokio::spawn(channel.clone().drive(events)).abort_handle();
        *lock(&channel.driver) = Some(driver);
        channel
    }

    /// The client gave up; only a new one can connect.
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    pub fn stop(&self) {
        if let Some(driver) = lock(&self.driver).take() {
            driver.abort();
        }
    }

    /// Replaces the targets, joins the new ones and reports the current state again.
    pub fn set_targets(self: &Arc<Self>, targets: Vec<Destination>) {
        let old = std::mem::replace(&mut *lock(&self.targets), targets.clone());
        if self.port.state() == PortState::Connected {
            let channel = self.clone();
            tokio::spawn(async move {
                for target in targets.iter().filter(|t| !old.contains(t)) {
                    channel.join(*target).await;
                }
            });
        }
        self.called_again.notify_one();
    }

    /// The connection states come from the event stream alone, which keeps them in order.
    async fn drive(self: Arc<Self>, mut events: Box<dyn EventStream>) {
        let fatal = until_fatal(self.port.as_ref());
        tokio::pin!(fatal);
        let mut now = State::Connecting;
        self.report(&now).await;
        loop {
            let next = tokio::select! {
                error = &mut fatal => {
                    self.failed.store(true, Ordering::Relaxed);
                    self.report(&State::Failed(error)).await;
                    return;
                }
                () = self.called_again.notified() => {
                    self.report(&now).await;
                    continue;
                }
                event = events.next() => match event {
                    None => return,
                    Some(PortEvent::Connected) => {
                        tokio::spawn(self.clone().join_all());
                        State::Connected
                    }
                    Some(PortEvent::Reconnecting { delay }) => {
                        State::Reconnecting(Some(unix_ms(delay)))
                    }
                    // A lost event may have been a new state.
                    Some(PortEvent::Lagged) => match self.port.state() {
                        PortState::Connected => {
                            // The lost event may have been the connection that needs the joins.
                            tokio::spawn(self.clone().join_all());
                            State::Connected
                        }
                        PortState::Backoff => State::Reconnecting(None),
                        PortState::Connecting | PortState::Closed => continue,
                    },
                    Some(PortEvent::Message(m)) => {
                        self.message(*m).await;
                        continue;
                    }
                },
            };
            if next != now {
                now = next;
                self.report(&now).await;
            }
        }
    }

    async fn report(&self, state: &State) {
        let (name, retry_at, error) = match state {
            State::Connecting => ("connecting", None, None),
            State::Connected => ("connected", None, None),
            State::Reconnecting(at) => ("reconnecting", *at, None),
            State::Failed(e) => ("failed", None, Some(e.data(self.locale))),
        };
        self.out
            .notify(
                "channel.state",
                json!({ "state": name, "retryAt": retry_at, "error": error }),
            )
            .await;
    }

    /// Only new messages of others go to Lazi.
    async fn message(&self, m: Incoming) {
        if m.code != CODE_CHAT || m.sender_id == self.bot_id {
            return;
        }
        let direct = m.direct();
        let Some(text) = m.text else {
            return;
        };
        let reply_ref = ReplyRef {
            clan_id: m.clan_id,
            channel_id: m.channel_id,
            message_id: m.id,
            sender_id: m.sender_id,
            sender_name: m.sender_name.clone(),
            topic_id: m.topic_id,
            mode: m.mode,
            is_public: m.is_public,
            raw_content: m.raw_content,
        }
        .encode();
        self.out
            .notify(
                "channel.message",
                json!({
                    "id": m.id.to_string(),
                    "chatId": m.channel_id.to_string(),
                    "direct": direct,
                    "senderId": m.sender_id.to_string(),
                    "senderName": m.sender_name,
                    "text": text,
                    "replyRef": reply_ref,
                }),
            )
            .await;
    }

    /// Without a join, Mezon delivers no messages. A failed join is not an error: sending joins
    /// again, and the next connection tries again.
    async fn join(&self, destination: Destination) {
        if let Destination::Channel { clan_id, .. } = destination {
            let _ = self.port.join_clan(clan_id).await;
        }
        let _ = self.port.join(destination).await;
    }

    /// After every connection: the targets, then the other DM channels of the bot.
    async fn join_all(self: Arc<Self>) {
        let targets = lock(&self.targets).clone();
        for target in &targets {
            self.join(*target).await;
        }
        let dms = self.port.list_dm_channels().await.unwrap_or_default();
        for channel_id in dms.into_iter().take(DM_JOIN_LIMIT) {
            let dm = Destination::Dm { channel_id };
            if !targets.contains(&dm) {
                self.join(dm).await;
            }
        }
    }
}

/// Connects and waits for the error that ends the client.
async fn until_fatal(port: &dyn MezonPort) -> PluginError {
    if let Err(e) = port.connect().await {
        return e;
    }
    port.closed().await;
    // A closed client answers with the reason.
    match port.connect().await {
        Err(e) => e,
        Ok(()) => Code::NotConnected.into(),
    }
}

fn unix_ms(from_now: Duration) -> u64 {
    let at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        + from_now;
    u64::try_from(at.as_millis()).unwrap_or(u64::MAX)
}
