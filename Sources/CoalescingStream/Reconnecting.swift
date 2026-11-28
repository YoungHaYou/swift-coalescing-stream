import Foundation

/// Exponential backoff with a cap and jitter.
///
/// Jitter matters: without it every client that lost the connection at the same moment
/// retries at the same moment, and the server falls over again (thundering herd).
public struct Backoff: Sendable, Equatable {
    public var base: Duration
    public var cap: Duration
    /// 0...1 — the delay is shortened by up to this fraction at random.
    public var jitter: Double

    public init(base: Duration = .milliseconds(500), cap: Duration = .seconds(30), jitter: Double = 0.2) {
        precondition((0...1).contains(jitter), "jitter must be within 0...1")
        self.base = base
        self.cap = cap
        self.jitter = jitter
    }

    /// Delay before retry number `attempt` (0-based). `random` returns a value in `0..<1`.
    public func delay(attempt: Int, random: () -> Double = { Double.random(in: 0..<1) }) -> Duration {
        let raw = base * (1 << min(max(attempt, 0), 30))
        return min(raw, cap) * (1 - jitter * random())
    }
}

/// A stream that reconnects with ``Backoff`` whenever the underlying connection fails.
///
/// ```swift
/// let quotes = ReconnectingStream(backoff: .init()) {
///     socket.connect(symbols)          // AsyncThrowingStream<Quote, Error>
/// }
/// ```
///
/// - The attempt counter resets as soon as a connection delivers an element.
/// - A connection that *finishes* (rather than throws) ends the stream — the server said goodbye.
/// - After `maxAttempts` consecutive failures the last error is rethrown.
public struct ReconnectingStream<Element: Sendable, C: Clock<Duration>>: AsyncSequence, Sendable {
    public typealias AsyncIterator = AsyncThrowingStream<Element, any Error>.Iterator

    let connect: @Sendable () -> AsyncThrowingStream<Element, any Error>
    let backoff: Backoff
    let clock: C
    let maxAttempts: Int

    public init(
        backoff: Backoff = .init(),
        clock: C,
        maxAttempts: Int = .max,
        connect: @escaping @Sendable () -> AsyncThrowingStream<Element, any Error>
    ) {
        self.connect = connect
        self.backoff = backoff
        self.clock = clock
        self.maxAttempts = maxAttempts
    }

    public func makeAsyncIterator() -> AsyncIterator {
        let (connect, backoff, clock, maxAttempts) = (connect, backoff, clock, maxAttempts)
        let stream = AsyncThrowingStream<Element, any Error> { continuation in
            let task = Task {
                var attempt = 0
                while !Task.isCancelled {
                    do {
                        for try await element in connect() {
                            attempt = 0
                            continuation.yield(element)
                        }
                        continuation.finish()
                        return
                    } catch {
                        if Task.isCancelled { break }
                        guard attempt < maxAttempts else {
                            continuation.finish(throwing: error)
                            return
                        }
                        try? await clock.sleep(for: backoff.delay(attempt: attempt))
                        attempt += 1
                    }
                }
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        }
        return stream.makeAsyncIterator()
    }
}

extension ReconnectingStream where C == ContinuousClock {
    public init(
        backoff: Backoff = .init(),
        maxAttempts: Int = .max,
        connect: @escaping @Sendable () -> AsyncThrowingStream<Element, any Error>
    ) {
        self.init(backoff: backoff, clock: ContinuousClock(), maxAttempts: maxAttempts, connect: connect)
    }
}

extension AsyncSequence where Self: Sendable, Element: Sendable {
    /// Drops elements whose version is not greater than the last one seen for the same key.
    ///
    /// Servers often replay recent messages after a reconnect, or deliver them out of order.
    /// ```swift
    /// quotes.droppingStale(by: \.symbol, version: \.sequence)
    /// ```
    public func droppingStale<Key: Hashable & Sendable, Version: Comparable & Sendable>(
        by key: @escaping @Sendable (Element) -> Key,
        version: @escaping @Sendable (Element) -> Version
    ) -> AsyncThrowingStream<Element, any Error> {
        AsyncThrowingStream { continuation in
            let task = Task {
                var latest: [Key: Version] = [:]
                do {
                    for try await element in self {
                        let k = key(element), v = version(element)
                        if let last = latest[k], v <= last { continue }
                        latest[k] = v
                        continuation.yield(element)
                    }
                    continuation.finish()
                } catch {
                    continuation.finish(throwing: error)
                }
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }
}
