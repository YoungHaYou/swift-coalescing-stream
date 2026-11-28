import Foundation

extension AsyncSequence where Self: Sendable, Element: Sendable {
    /// Collects elements for `interval`, keeps only the newest one per key,
    /// and emits them as one ``Batch``.
    ///
    /// Use it when updates arrive faster than the UI can draw them — market quotes,
    /// sensor readings, presence, download progress for many files.
    ///
    /// ```swift
    /// for try await batch in socket.quotes.coalesced(by: \.symbol, every: .milliseconds(100)) {
    ///     state.apply(batch.elements)   // one UI update per 100 ms, not per tick
    /// }
    /// ```
    ///
    /// - Nothing is emitted for a window with no input.
    /// - When the upstream finishes, whatever is buffered is emitted, then the stream finishes.
    /// - Cancelling the consumer cancels the upstream iteration.
    public func coalesced<Key: Hashable & Sendable, C: Clock>(
        by key: @escaping @Sendable (Element) -> Key,
        every interval: C.Duration,
        clock: C,
        isNewer: @escaping @Sendable (Element, Element) -> Bool = { _, _ in true }
    ) -> AsyncThrowingStream<Batch<Element>, any Error> where C.Duration: Sendable {
        AsyncThrowingStream { continuation in
            let buffer = Locked(LatestBuffer<Key, Element>(isNewer: isNewer))

            let flush: @Sendable () -> Void = {
                let batch: Batch<Element>? = buffer.withLock { $0.isEmpty ? nil : $0.drain() }
                if let batch { continuation.yield(batch) }
            }

            let ticker = Task {
                while !Task.isCancelled {
                    do { try await clock.sleep(for: interval) } catch { return }
                    flush()
                }
            }

            let consumer = Task {
                do {
                    for try await element in self {
                        buffer.withLock { $0.insert(element, for: key(element)) }
                    }
                    ticker.cancel()
                    flush()
                    continuation.finish()
                } catch {
                    ticker.cancel()
                    flush()
                    continuation.finish(throwing: error)
                }
            }

            continuation.onTermination = { _ in
                ticker.cancel()
                consumer.cancel()
            }
        }
    }

    /// ``coalesced(by:every:clock:isNewer:)`` on the continuous clock.
    public func coalesced<Key: Hashable & Sendable>(
        by key: @escaping @Sendable (Element) -> Key,
        every interval: Duration,
        isNewer: @escaping @Sendable (Element, Element) -> Bool = { _, _ in true }
    ) -> AsyncThrowingStream<Batch<Element>, any Error> {
        coalesced(by: key, every: interval, clock: ContinuousClock(), isNewer: isNewer)
    }
}

/// Minimal lock box so the package supports iOS 16 (no `Synchronization.Mutex`).
final class Locked<Value>: @unchecked Sendable {
    private var value: Value
    private let lock = NSLock()
    init(_ value: Value) { self.value = value }
    func withLock<R>(_ body: (inout Value) throws -> R) rethrows -> R {
        lock.lock()
        defer { lock.unlock() }
        return try body(&value)
    }
}
