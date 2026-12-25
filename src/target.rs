//! The opaque strings this plugin hands to Lazi: target ids, chat ids and reply references.
//! Lazi stores them, so their format must never change (README, "Target format").

use serde::{Deserialize, Serialize};

use crate::protocol::Target;

/// Longest `replyRef`.
pub const REPLY_REF_MAX: usize = 32 * 1024;
/// Longest sender name kept in a `replyRef`, in characters.
const NAME_MAX: usize = 128;

/// Where a message goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Destination {
    Dm {
        channel_id: i64,
    },
    Channel {
        clan_id: i64,
        channel_id: i64,
        thread: bool,
        public: bool,
    },
}

/// A Mezon id: a positive `i64` in decimal digits.
pub fn parse_id(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok().filter(|v| *v > 0)
}

impl Destination {
    pub fn from_target(t: &Target) -> Option<Self> {
        match (&t.dm, &t.id) {
            (Some(chat), None) => Some(Destination::Dm {
                channel_id: parse_id(chat)?,
            }),
            (None, Some(id)) => Self::parse(id),
            _ => None,
        }
    }

    /// Reads `<clan_id>/<channel_id>/<channel|thread>/<public|private>`.
    fn parse(id: &str) -> Option<Self> {
        let mut parts = id.split('/');
        let destination = Destination::Channel {
            clan_id: parse_id(parts.next()?)?,
            channel_id: parse_id(parts.next()?)?,
            thread: match parts.next()? {
                "thread" => true,
                "channel" => false,
                _ => return None,
            },
            public: match parts.next()? {
                "public" => true,
                "private" => false,
                _ => return None,
            },
        };
        parts.next().is_none().then_some(destination)
    }

    pub fn channel_id(&self) -> i64 {
        match self {
            Destination::Dm { channel_id } | Destination::Channel { channel_id, .. } => *channel_id,
        }
    }
}

/// The `id` of a channel or thread in `channel.targets`.
pub fn target_id(clan_id: i64, channel_id: i64, thread: bool, public: bool) -> String {
    let kind = if thread { "thread" } else { "channel" };
    let visibility = if public { "public" } else { "private" };
    format!("{clan_id}/{channel_id}/{kind}/{visibility}")
}

/// What a reply needs to know about the message it answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplyRef {
    pub clan_id: i64,
    pub channel_id: i64,
    pub message_id: i64,
    pub sender_id: i64,
    pub sender_name: String,
    pub topic_id: Option<i64>,
    pub mode: i32,
    pub is_public: bool,
    /// The content JSON as received, quoted above the reply; empty when it was too long.
    pub raw_content: String,
}

impl ReplyRef {
    /// At most [`REPLY_REF_MAX`] bytes: a long content is left out.
    pub fn encode(mut self) -> String {
        self.sender_name = self.sender_name.chars().take(NAME_MAX).collect();
        let full = self.to_json();
        if full.len() <= REPLY_REF_MAX {
            return full;
        }
        self.raw_content.clear();
        self.to_json()
    }

    fn to_json(&self) -> String {
        // Numbers and strings only: this cannot fail.
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn decode(s: &str) -> Option<Self> {
        serde_json::from_str(s).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(id: &str) -> Option<Destination> {
        Destination::from_target(&Target {
            dm: None,
            id: Some(id.into()),
        })
    }

    #[test]
    fn target_ids_round_trip_in_the_documented_format() {
        assert_eq!(target_id(7, 9, false, true), "7/9/channel/public");
        assert_eq!(target_id(7, 9, true, false), "7/9/thread/private");
        for (thread, public) in [(false, false), (false, true), (true, false), (true, true)] {
            assert_eq!(
                parse(&target_id(7, i64::MAX, thread, public)),
                Some(Destination::Channel {
                    clan_id: 7,
                    channel_id: i64::MAX,
                    thread,
                    public
                })
            );
        }
        for bad in [
            "",
            "7/9",
            "7/9/channel",
            "7/9/voice/public",
            "7/9/channel/hidden",
            "7/9/channel/public/x",
            "0/9/channel/public",
            "7/-9/channel/public",
            "7/+9/channel/public",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_target_is_either_a_dm_or_an_id() {
        let target = |dm: Option<&str>, id: Option<&str>| Target {
            dm: dm.map(Into::into),
            id: id.map(Into::into),
        };
        assert_eq!(
            Destination::from_target(&target(Some("11"), None)),
            Some(Destination::Dm { channel_id: 11 })
        );
        assert_eq!(Destination::from_target(&target(None, None)), None);
        let both = target(Some("11"), Some("7/9/channel/public"));
        assert_eq!(Destination::from_target(&both), None);
    }

    #[test]
    fn reply_refs_stay_within_the_limit() {
        let reply = |raw: String| ReplyRef {
            clan_id: 0,
            channel_id: 11,
            message_id: 77,
            sender_id: 42,
            sender_name: "\u{1}".repeat(50_000),
            topic_id: Some(5),
            mode: 4,
            is_public: false,
            raw_content: raw,
        };
        let short = reply(r#"{"t":"hi"}"#.into()).encode();
        let back = ReplyRef::decode(&short).expect("valid reference");
        assert_eq!(back.raw_content, r#"{"t":"hi"}"#);
        assert_eq!((back.message_id, back.topic_id), (77, Some(5)));

        // Every quote takes two bytes once it is inside a JSON string.
        let long = reply("\"".repeat(20_000)).encode();
        assert!(long.len() <= REPLY_REF_MAX);
        let back = ReplyRef::decode(&long).expect("valid reference");
        assert_eq!((back.raw_content.as_str(), back.sender_id), ("", 42));
        assert_eq!(ReplyRef::decode("x"), None);
    }
}
