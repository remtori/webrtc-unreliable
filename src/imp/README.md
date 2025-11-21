# WebRTC Unreliable

Forked from https://github.com/kyren/webrtc-unreliable/tree/37242512992d2be5d7ceb4e0aa4a6392953a780f

## Changes from original version

- `sdp::parse_sdp_fields` convert from accepting a `Stream` to just plain old `Vec<u8>`, sdp descriptor is relatively small in size so this just make the API easiser to use.
- Go all in for `tokio`, the runtime will be `tokio` anyway, no need to use `futures_*` as a common abstraction.
