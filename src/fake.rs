//! A Mezon that never connects: it records calls and answers as the test says.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::sync::{broadcast, watch};

use crate::error::{Code, PluginError};
use crate::mezon::{
    BoxFuture, ChannelInfo, ClanInfo, EventStream, MezonConnector, MezonPort, Outgoing, PortEvent,
    PortResult, PortState,
};
use crate::protocol::{Secret, lock};
use crate::target::Destination;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Call {
    Authenticate,
    Connect,
    JoinClan(i64),
    Join(Destination),
    ListDms,
    ListClans,
    ListChannels(i64),
    Send(Destination, Outgoing),
    Shutdown,
}

/// The answer of one call; without a script a call succeeds.
#[derive(Debug, Clone)]
pub enum Answer {
    Fail(PluginError),
    Hang,
}

type Script = Mutex<VecDeque<Answer>>;

async fn next(script: &Script) -> PortResult<()> {
    let answer = lock(script).pop_front();
    match answer {
        None => Ok(()),
        Some(Answer::Fail(e)) => Err(e),
        Some(Answer::Hang) => std::future::pending().await,
    }
}

pub struct FakeMezon {
    calls: Mutex<Vec<Call>>,
    /// `(bot_id, token)` of every client built.
    pub built: Mutex<Vec<(i64, String)>>,
    pub authenticate: Script,
    pub connect: Script,
    pub send: Script,
    pub shutdown: Script,
    /// Joining this channel fails.
    pub broken_channel: Mutex<Option<i64>>,
    pub dms: Mutex<Vec<i64>>,
    pub clans: Mutex<Vec<ClanInfo>>,
    pub channels: Mutex<Vec<ChannelInfo>>,
    state: watch::Sender<PortState>,
    events: broadcast::Sender<PortEvent>,
}

impl FakeMezon {
    pub fn new() -> Arc<Self> {
        Arc::new(FakeMezon {
            calls: Mutex::default(),
            built: Mutex::default(),
            authenticate: Mutex::default(),
            connect: Mutex::default(),
            send: Mutex::default(),
            shutdown: Mutex::default(),
            broken_channel: Mutex::default(),
            dms: Mutex::default(),
            clans: Mutex::default(),
            channels: Mutex::default(),
            state: watch::channel(PortState::Connecting).0,
            events: broadcast::channel(64).0,
        })
    }

    pub fn calls(&self) -> Vec<Call> {
        lock(&self.calls).clone()
    }

    pub fn clear_calls(&self) {
        lock(&self.calls).clear();
    }

    pub fn set_state(&self, state: PortState) {
        self.state.send_replace(state);
    }

    pub fn emit(&self, event: PortEvent) {
        // Without a running channel nobody listens.
        let _ = self.events.send(event);
    }

    fn record(&self, call: Call) {
        lock(&self.calls).push(call);
    }
}

struct FakeEvents(broadcast::Receiver<PortEvent>);

impl EventStream for FakeEvents {
    fn next(&mut self) -> BoxFuture<'_, Option<PortEvent>> {
        Box::pin(async move { self.0.recv().await.ok() })
    }
}

impl MezonPort for FakeMezon {
    fn authenticate(&self) -> BoxFuture<'_, PortResult<()>> {
        self.record(Call::Authenticate);
        Box::pin(next(&self.authenticate))
    }

    fn connect(&self) -> BoxFuture<'_, PortResult<()>> {
        self.record(Call::Connect);
        Box::pin(next(&self.connect))
    }

    fn state(&self) -> PortState {
        *self.state.borrow()
    }

    fn closed(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.subscribe();
            while *state.borrow_and_update() != PortState::Closed {
                if state.changed().await.is_err() {
                    return;
                }
            }
        })
    }

    fn events(&self) -> Box<dyn EventStream> {
        Box::new(FakeEvents(self.events.subscribe()))
    }

    fn join_clan(&self, clan_id: i64) -> BoxFuture<'_, PortResult<()>> {
        self.record(Call::JoinClan(clan_id));
        Box::pin(async { Ok(()) })
    }

    fn join(&self, destination: Destination) -> BoxFuture<'_, PortResult<()>> {
        self.record(Call::Join(destination));
        let broken = *lock(&self.broken_channel) == Some(destination.channel_id());
        Box::pin(async move {
            if broken {
                return Err(Code::Forbidden.into());
            }
            Ok(())
        })
    }

    fn list_dm_channels(&self) -> BoxFuture<'_, PortResult<Vec<i64>>> {
        self.record(Call::ListDms);
        let list = lock(&self.dms).clone();
        Box::pin(async move { Ok(list) })
    }

    fn list_clans(&self) -> BoxFuture<'_, PortResult<Vec<ClanInfo>>> {
        self.record(Call::ListClans);
        let list = lock(&self.clans).clone();
        Box::pin(async move { Ok(list) })
    }

    fn list_channels(&self, clan_id: i64) -> BoxFuture<'_, PortResult<Vec<ChannelInfo>>> {
        self.record(Call::ListChannels(clan_id));
        let list = lock(&self.channels).clone();
        Box::pin(async move { Ok(list) })
    }

    fn send(&self, destination: Destination, message: Outgoing) -> BoxFuture<'_, PortResult<()>> {
        self.record(Call::Send(destination, message));
        Box::pin(next(&self.send))
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.record(Call::Shutdown);
        Box::pin(async move {
            let _ = next(&self.shutdown).await;
        })
    }
}

/// Hands out the one [`FakeMezon`].
pub struct FakeConnector(pub Arc<FakeMezon>);

impl MezonConnector for FakeConnector {
    fn client(&self, bot_id: i64, token: &Secret) -> PortResult<Arc<dyn MezonPort>> {
        lock(&self.0.built).push((bot_id, token.expose().to_string()));
        Ok(self.0.clone())
    }
}
