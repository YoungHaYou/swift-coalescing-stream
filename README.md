# CoalescingStream

[![CI](https://github.com/YoungHaYou/swift-coalescing-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/YoungHaYou/swift-coalescing-stream/actions/workflows/ci.yml)
![Swift 6](https://img.shields.io/badge/Swift-6-F05138?logo=swift&logoColor=white)
![Platforms](https://img.shields.io/badge/platforms-iOS%2016%20%7C%20macOS%2013%20%7C%20tvOS%20%7C%20watchOS%20%7C%20visionOS-lightgrey)
![SPM](https://img.shields.io/badge/SPM-compatible-brightgreen)

**Draw real-time data in SwiftUI without drowning the main thread.**
Three small `AsyncSequence` tools for feeds that update faster than a screen can redraw — market quotes, sensor readings, presence, upload progress.

[한국어 README](README.ko.md)

```swift
let quotes = ReconnectingStream { socket.connect(symbols) }    // reconnect with backoff + jitter
    .droppingStale(by: \.symbol, version: \.sequence)          // ignore replays after reconnect
    .coalesced(by: \.symbol, every: .milliseconds(100))        // ≤ 10 UI updates per second

for try await batch in quotes {
    state.apply(batch.elements)
}
```

## Why

A trading screen can receive several hundred ticks per second. Writing each tick into an `@Observable` model re-evaluates SwiftUI views every time; scrolling stutters and the battery drains, even though the user can't perceive more than a few updates per second.

| Problem | Tool |
|---|---|
| Updates arrive faster than the UI can draw | `coalesced(by:every:)` — keep only the newest value per key, emit once per window |
| The connection drops, and every client reconnects at the same instant | `ReconnectingStream` — exponential backoff, cap, jitter; resets after a successful message |
| After reconnecting, the server replays or reorders messages | `droppingStale(by:version:)` — drop anything not newer than what you already have |

In the included test, **3,000 ticks across 3 symbols become a handful of batches, and the final price of every symbol is preserved.**

## Installation

```swift
// Package.swift
.package(url: "https://github.com/YoungHaYou/swift-coalescing-stream", from: "0.1.0")

.target(name: "YourApp", dependencies: [
    .product(name: "CoalescingStream", package: "swift-coalescing-stream"),
])
```

Or in Xcode: **File → Add Package Dependencies…** and paste the URL.

## Usage

### `coalesced(by:every:)`

```swift
for try await batch in ticks.coalesced(by: \.symbol, every: .milliseconds(100)) {
    batch.elements   // newest tick per symbol that changed in the window, first-seen order
    batch.received   // how many upstream ticks this batch replaces
}
```

- Empty windows emit nothing.
- When the upstream finishes or throws, buffered values are flushed first.
- Cancelling the consuming task (e.g. leaving a screen that used `.task`) cancels the upstream.
- Pass `isNewer:` to reject late, out-of-order updates inside a window, and `clock:` to control time in tests.

### `ReconnectingStream`

```swift
let stream = ReconnectingStream(
    backoff: Backoff(base: .milliseconds(500), cap: .seconds(30), jitter: 0.2),
    maxAttempts: 10
) {
    socket.connect()   // returns AsyncThrowingStream<Element, Error>
}
```

- A connection that **throws** is retried after `backoff.delay(attempt:)`.
- A connection that **finishes** ends the stream (the server closed it on purpose).
- The attempt counter resets as soon as a connection delivers an element.

### `droppingStale(by:version:)`

```swift
stream.droppingStale(by: \.symbol, version: \.sequence)
```

Keeps a per-key high-water mark and drops anything at or below it.

## Example

[`Examples/Watchlist`](Examples/Watchlist/Watchlist.swift) is a complete SwiftUI watchlist (model + view) that shows `received ticks → redraws` at the bottom of the list. It is compiled in CI, so it stays in sync with the API.

## Design notes

- **The core is a value type.** [`LatestBuffer`](Sources/CoalescingStream/LatestBuffer.swift) has no concurrency and no clock, so the interesting logic is tested synchronously.
- **Time is injected.** Every time-based API takes a `Clock`; tests use a clock that never sleeps, so a 30-second backoff is verified in microseconds.
- **Lifetime follows the consumer.** Each operator cancels its upstream in `onTermination`, so cancellation propagates from the view down to the socket.
- **No dependencies, Swift 6 strict concurrency, iOS 16+.** A small `NSLock` box is used instead of `Synchronization.Mutex` to keep iOS 16 support.

## Requirements

- Swift 6.0+ (Xcode 16+)
- iOS 16 · macOS 13 · tvOS 16 · watchOS 9 · visionOS 1

## License

MIT
