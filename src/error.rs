//! Errors shown to the user. Every text is fixed: no server text, parameter or token gets in.

use std::time::Duration;

use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Locale {
    #[default]
    En,
    Vi,
}

impl Locale {
    /// Anything but Vietnamese is English.
    pub fn parse(s: &str) -> Self {
        match s.split(['-', '_']).next() {
            Some("vi") => Locale::Vi,
            _ => Locale::En,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    BotIdInvalid,
    TokenEmpty,
    AuthFailed,
    NotConnected,
    Forbidden,
    ChannelNotFound,
    RateLimited,
    Rejected,
    Network,
    Timeout,
    Server,
    BadResponse,
}

impl Code {
    #[cfg(test)]
    pub const ALL: [Code; 12] = [
        Code::BotIdInvalid,
        Code::TokenEmpty,
        Code::AuthFailed,
        Code::NotConnected,
        Code::Forbidden,
        Code::ChannelNotFound,
        Code::RateLimited,
        Code::Rejected,
        Code::Network,
        Code::Timeout,
        Code::Server,
        Code::BadResponse,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Code::BotIdInvalid => "MZN_BOT_ID_INVALID",
            Code::TokenEmpty => "MZN_TOKEN_EMPTY",
            Code::AuthFailed => "MZN_AUTH_FAILED",
            Code::NotConnected => "MZN_NOT_CONNECTED",
            Code::Forbidden => "MZN_FORBIDDEN",
            Code::ChannelNotFound => "MZN_CHANNEL_NOT_FOUND",
            Code::RateLimited => "MZN_RATE_LIMITED",
            Code::Rejected => "MZN_REJECTED",
            Code::Network => "MZN_NETWORK",
            Code::Timeout => "MZN_TIMEOUT",
            Code::Server => "MZN_SERVER",
            Code::BadResponse => "MZN_BAD_RESPONSE",
        }
    }

    fn retryable(self) -> bool {
        matches!(
            self,
            Code::NotConnected
                | Code::RateLimited
                | Code::Network
                | Code::Timeout
                | Code::Server
                | Code::BadResponse
        )
    }

    /// `(message, hint)`.
    pub fn text(self, locale: Locale) -> (&'static str, &'static str) {
        match locale {
            Locale::En => self.text_en(),
            Locale::Vi => self.text_vi(),
        }
    }

    fn text_en(self) -> (&'static str, &'static str) {
        match self {
            Code::BotIdInvalid => (
                "Enter the bot ID as a number.",
                "Copy it from your bot's page in the Mezon Developer Portal.",
            ),
            Code::TokenEmpty => (
                "Enter the bot token.",
                "Copy it from your bot's page in the Mezon Developer Portal.",
            ),
            Code::AuthFailed => (
                "Mezon rejected the bot ID or token.",
                "Check the bot ID, or reset the token in the Mezon Developer Portal and paste the new one.",
            ),
            Code::NotConnected => (
                "Lazi is not connected to Mezon.",
                "Wait until the status shows Connected, then try again.",
            ),
            Code::Forbidden => (
                "The bot can't post in this channel.",
                "Install the bot in the clan, or add it to the private channel.",
            ),
            Code::ChannelNotFound => (
                "This channel no longer exists.",
                "Choose another destination.",
            ),
            Code::RateLimited => (
                "Mezon is limiting messages from the bot.",
                "Lazi sends the message again shortly.",
            ),
            Code::Rejected => (
                "Mezon rejected the message.",
                "Check for an update of the Mezon plugin in Settings › Integrations.",
            ),
            Code::Network => (
                "Can't reach Mezon.",
                "Check your network connection. Lazi keeps trying to reconnect.",
            ),
            Code::Timeout => ("Mezon took too long to respond.", "Try again."),
            Code::Server => ("Mezon is having problems.", "Try again later."),
            Code::BadResponse => (
                "Lazi can't read Mezon's response.",
                "Check for an update of the Mezon plugin in Settings › Integrations.",
            ),
        }
    }

    fn text_vi(self) -> (&'static str, &'static str) {
        match self {
            Code::BotIdInvalid => (
                "Nhập bot ID dạng số.",
                "Chép nó từ trang của bot trên Mezon Developer Portal.",
            ),
            Code::TokenEmpty => (
                "Nhập bot token.",
                "Chép nó từ trang của bot trên Mezon Developer Portal.",
            ),
            Code::AuthFailed => (
                "Mezon từ chối bot ID hoặc token.",
                "Kiểm tra bot ID, hoặc tạo lại token trên Mezon Developer Portal rồi dán token mới.",
            ),
            Code::NotConnected => (
                "Lazi chưa kết nối tới Mezon.",
                "Chờ đến khi Lazi kết nối xong rồi thử lại.",
            ),
            Code::Forbidden => (
                "Bot không gửi được tin vào channel này.",
                "Cài bot vào clan, hoặc thêm bot vào channel riêng tư.",
            ),
            Code::ChannelNotFound => ("Channel này không còn tồn tại.", "Chọn đích khác."),
            Code::RateLimited => (
                "Mezon đang giới hạn số tin của bot.",
                "Lazi sẽ sớm gửi lại tin.",
            ),
            Code::Rejected => (
                "Mezon từ chối tin nhắn.",
                "Kiểm tra bản cập nhật của plugin Mezon ở Cài đặt › Tích hợp.",
            ),
            Code::Network => (
                "Không kết nối được tới Mezon.",
                "Kiểm tra kết nối mạng. Lazi vẫn tiếp tục thử kết nối lại.",
            ),
            Code::Timeout => ("Mezon phản hồi quá lâu.", "Thử lại."),
            Code::Server => ("Mezon đang gặp sự cố.", "Thử lại sau."),
            Code::BadResponse => (
                "Lazi không đọc được phản hồi của Mezon.",
                "Kiểm tra bản cập nhật của plugin Mezon ở Cài đặt › Tích hợp.",
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginError {
    pub code: Code,
    /// The `id` of the account field that caused it.
    pub field: Option<&'static str>,
    pub retryable: bool,
    pub retry_after: Option<Duration>,
}

impl From<Code> for PluginError {
    fn from(code: Code) -> Self {
        PluginError {
            code,
            field: match code {
                Code::BotIdInvalid => Some(crate::plugin::FIELD_BOT_ID),
                Code::TokenEmpty => Some(crate::plugin::FIELD_TOKEN),
                _ => None,
            },
            retryable: code.retryable(),
            retry_after: None,
        }
    }
}

impl PluginError {
    /// Trying the same request again cannot help.
    pub fn permanent(code: Code) -> Self {
        PluginError {
            retryable: false,
            ..code.into()
        }
    }

    /// `error.data` of the protocol.
    pub fn data(&self, locale: Locale) -> Value {
        let (message, hint) = self.code.text(locale);
        json!({
            "code": self.code.as_str(),
            "message": message,
            "hint": hint,
            "field": self.field,
            "retryable": self.retryable,
            // Rounded up, so that Lazi never tries too early.
            "retryAfterSecs": self.retry_after.map(|d| d.as_secs() + u64::from(d.subsec_nanos() > 0)),
        })
    }
}
