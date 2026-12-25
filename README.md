# lazi-plugin-mezon

The Mezon plugin for Lazi. It connects one [Mezon](https://mezon.ai) bot, sends the messages Lazi gives it and passes on the messages the bot receives.

Lazi starts the plugin as its own process and talks to it in JSON-RPC 2.0, one message per line: requests on stdin, answers and notifications on stdout. This is version 1 of the Lazi plugin protocol. The plugin shares no code with Lazi.

Pairing, commands, message templates, the send queue, rate limits and storage are in Lazi. The plugin writes no file and no log. The bot token arrives on stdin, stays in memory and goes only to Mezon.

## Build

You need stable Rust (see `rust-version` in `Cargo.toml`) and a C compiler for the TLS library.

```sh
cargo build --release --locked
```

Checks, the same as in CI. No test connects to Mezon.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

## Run it in Lazi

Lazi runs a plugin from a folder that has `plugin.json` and the executable, named `plugin`:

```sh
mkdir -p dist
cp plugin.json dist/
cp target/release/lazi-plugin-mezon dist/plugin
```

In Lazi, open Settings › Integrations, click "Add from folder" and choose `dist`. After a new build, copy the executable again; Lazi uses it the next time it starts the plugin.

## Target format

Lazi stores these strings and computes them itself when it moves an old Mezon configuration, so the format must not change between versions. IDs are Mezon IDs in decimal digits, without a sign or leading zeros.

| String | Format | Example |
|---|---|---|
| `chatId`, and `dm` of a target | `<channel_id>` | `1840273645519872001` |
| group `id` | `<clan_id>` | `1840273645519872002` |
| target `id` | `<clan_id>/<channel_id>/<kind>/<visibility>` | `1840273645519872002/1840273645519872003/thread/private` |

- `<kind>` is `thread` when `is_thread` is true, else `channel`.
- `<visibility>` is `public` when `is_public` is true, else `private`.

`replyRef` is JSON text that only this plugin reads, at most 32 KiB. A quoted message that does not fit is left out of it.

`retryAt` of `channel.state` is in Unix milliseconds.

## Not verified

Lazi accepts commands based on `senderId`, `chatId` and `direct`. The plugin reads them from the envelope of a message (`sender_id`, `channel_id`, `clan_id`, `mode`), never from its content. A message is direct when `clan_id` is 0 and `mode` is not that of a group chat (3).

It is not verified that the Mezon gateway overwrites these four values instead of passing on what the sender's client sent. Check this with a real bot before the first release.

## Release

Set the same version in `plugin.json` and `Cargo.toml`. A release has one gzip file per system, each with only the executable in it:

- `mezon-<version>-macos-aarch64.gz`
- `mezon-<version>-macos-x86_64.gz`
- `mezon-<version>-linux-aarch64.gz`
- `mezon-<version>-linux-x86_64.gz`

The `size` and `sha256` in the plugin catalog are those of the executable before compression.

## License

[Apache-2.0](LICENSE)
