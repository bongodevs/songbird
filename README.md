[![crates.io badge]][crates.io] [![build badge]][build] [![docs badge]][docs] [![current docs badge]][current docs] [![next docs badge]][next docs] [![msrv badge]][msrv] [![license badge]][license] [![guild badge]][guild]

# Songbird

![](songbird.png)

Songbird is an async, cross-library compatible voice system for Discord, written in Rust.
The library offers:
 * A standalone gateway frontend compatible with [serenity] and [twilight] using the
 `"gateway"` and `"[serenity/twilight]"` plus `"[rustls/native]"` features. You can even run
 driverless, to help manage your [lavalink] sessions.
 * A standalone driver for voice calls, via the `"driver"` feature. If you can create
 a `ConnectionInfo` using any other gateway, or language for your bot, then you
 can run the songbird voice driver.
 * Voice receive and RT(C)P packet handling via the `"receive"` feature.
 * And, by default, a fully featured voice system featuring events, queues,
 seeking on compatible streams, shared multithreaded audio stream caches,
 and direct Opus data passthrough from DCA files.

## Intents
Songbird's gateway functionality requires you to specify the `GUILD_VOICE_STATES` intent.

## Codec support
Songbird supports all [codecs and formats provided by Symphonia] (pure-Rust), with Opus encoding and decoding provided by pure-Rust [opus-rs] (zero C / `libopus` dependencies).

**By default, *Songbird will not request any codecs from Symphonia*.** To include additional codecs or enable the built-in `all-codecs` feature:

```toml
# Including songbird alone gives you pure-Rust Opus encode/decode and DCA passthrough.
[dependencies.songbird]
version = "0.6.1"
features = ["driver", "rustls", "tungstenite", "all-codecs"]

# Or select specific Symphonia codecs yourself:
[dependencies.symphonia]
version = "0.5"
features = ["aac", "mp3", "isomp4", "alac"]
```

## Audio filters & crossfade
Songbird's driver and mixer provide:
 * Pure-Rust per-track `AudioFilter` processing (`TrackHandle::set_filter` / `clear_filters`), with zero-allocation buffer swaps on the mixer hot path.
 * Native mixer crossfading (`Driver::crossfade`) with configurable duration, gain curves, and gapless queued handoff.

## Dependencies
- **Zero C codec/TLS dependencies in the driver**: Opus uses [opus-rs] and `rustls` enables WebPKI roots without bundling `ring` or `aws-lc-rs`, so the application can install any `rustls::crypto::CryptoProvider` (for example `rustls-rustcrypto` for 100% pure-Rust TLS).
- **yt-dlp / youtube-dl (optional)**: Only needed if using the `YoutubeDl` external process source.

## Examples
Full examples showing various types of functionality and integrations can be found in [this crate's examples directory].

## Contributing
If you want to help out or file an issue, please look over [our contributor guidelines]!

## Attribution
Songbird's logo is based upon the copyright-free image ["Black-Capped Chickadee"] by George Gorgas White.

[serenity]: https://github.com/serenity-rs/serenity
[twilight]: https://github.com/twilight-rs/twilight
["Black-Capped Chickadee"]: https://www.oldbookillustrations.com/illustrations/black-capped-chickadee/
[lavalink]: https://github.com/freyacodes/Lavalink
[this crate's examples directory]: https://github.com/serenity-rs/songbird/tree/current/examples
[our contributor guidelines]: CONTRIBUTING.md
[codecs and formats provided by Symphonia]: https://github.com/pdeljanov/Symphonia#formats-demuxers
[opus-rs]: https://github.com/restsend/opus-rs

<!-- Badges -->
[crates.io]: https://crates.io/crates/songbird
[crates.io badge]: https://img.shields.io/crates/v/songbird.svg?style=flat-square
[build]: https://github.com/serenity-rs/songbird/actions
[build badge]: https://img.shields.io/github/actions/workflow/status/serenity-rs/songbird/ci.yml?branch=current&style=flat-square
[docs]: https://docs.rs/songbird/
[docs badge]: https://img.shields.io/badge/docs-online-informational?style=flat-square
[current docs]: https://serenity-rs.github.io/songbird/current/songbird/index.html
[current docs badge]: https://img.shields.io/badge/docs-current-4d76ae.svg?style=flat-square
[next docs]: https://serenity-rs.github.io/songbird/next/songbird/index.html
[next docs badge]: https://img.shields.io/badge/docs-next-4d76ae.svg?style=flat-square
[msrv]: https://doc.rust-lang.org/1.88.0/
[msrv badge]: https://img.shields.io/badge/rust-1.88+-93450a.svg?style=flat-square
[license]: LICENSE
[license badge]: https://img.shields.io/crates/l/songbird.svg?style=flat-square&color=yellow
[guild]: https://discord.gg/serenity-rs
[guild badge]: https://img.shields.io/discord/381880193251409931.svg?style=flat-square&colorB=7289DA
