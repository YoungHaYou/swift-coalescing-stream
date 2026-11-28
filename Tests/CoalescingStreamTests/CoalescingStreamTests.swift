import Foundation
import Testing
@testable import CoalescingStream

struct Tick: Sendable, Equatable {
    let symbol: String
    let price: Int
    let seq: Int
}

/// A clock that never waits — lets backoff tests run instantly.
struct ImmediateClock: Clock {
    typealias Duration = Swift.Duration
    var now: ContinuousClock.Instant { ContinuousClock().now }
    var minimumResolution: Duration { .zero }
    func sleep(until deadline: ContinuousClock.Instant, tolerance: Duration?) async throws {
        try Task.checkCancellation()
        await Task.yield()
    }
}

func finite<T: Sendable>(_ values: [T]) -> AsyncStream<T> {
    AsyncStream { c in
        for v in values { c.yield(v) }
        c.finish()
    }
}

@Suite("LatestBuffer")
struct LatestBufferTests {
    @Test func keepsNewestPerKeyInFirstSeenOrder() {
        var buffer = LatestBuffer<String, Tick> { $0.seq > $1.seq }
        buffer.insert(Tick(symbol: "B", price: 1, seq: 1), for: "B")
        buffer.insert(Tick(symbol: "A", price: 1, seq: 2), for: "A")
        buffer.insert(Tick(symbol: "B", price: 2, seq: 3), for: "B")
        buffer.insert(Tick(symbol: "A", price: 0, seq: 1), for: "A")  // late, older update

        let batch = buffer.drain()
        #expect(batch.elements.map(\.symbol) == ["B", "A"])
        #expect(batch.elements.map(\.price) == [2, 1])
        #expect(batch.received == 4)
        #expect(buffer.isEmpty)
    }
}

@Suite("coalesced")
struct CoalescedTests {
    @Test("3,000 ticks collapse into far fewer batches without losing the final values")
    func collapsesBurst() async throws {
        let ticks = (1...3_000).map { Tick(symbol: ["A", "B", "C"][$0 % 3], price: $0, seq: $0) }
        var batches: [Batch<Tick>] = []
        for try await batch in finite(ticks).coalesced(by: \.symbol, every: .milliseconds(5)) {
            batches.append(batch)
        }

        #expect(batches.map(\.received).reduce(0, +) == 3_000)
        #expect(batches.count < 300)
        var last: [String: Int] = [:]
        for batch in batches { for t in batch.elements { last[t.symbol] = t.price } }
        #expect(last == ["A": 3_000, "B": 2_998, "C": 2_999])
    }

    @Test("emits nothing for an empty upstream")
    func emptyUpstream() async throws {
        var count = 0
        for try await _ in finite([Tick]()).coalesced(by: \.symbol, every: .milliseconds(1)) { count += 1 }
        #expect(count == 0)
    }

    @Test("forwards upstream errors after flushing what was buffered")
    func forwardsErrors() async {
        struct Boom: Error {}
        let upstream = AsyncThrowingStream<Tick, any Error> { c in
            c.yield(Tick(symbol: "A", price: 1, seq: 1))
            c.finish(throwing: Boom())
        }
        var received: [Tick] = []
        await #expect(throws: Boom.self) {
            for try await batch in upstream.coalesced(by: \.symbol, every: .seconds(60)) {
                received += batch.elements
            }
        }
        #expect(received == [Tick(symbol: "A", price: 1, seq: 1)])
    }
}

@Suite("Backoff")
struct BackoffTests {
    let policy = Backoff(base: .milliseconds(500), cap: .seconds(30), jitter: 0.2)

    @Test(arguments: [(0, 500), (1, 1_000), (2, 2_000), (5, 16_000)])
    func doublesWithoutJitter(attempt: Int, ms: Int) {
        #expect(policy.delay(attempt: attempt, random: { 0 }) == .milliseconds(ms))
    }

    @Test func capsAndNeverOverflows() {
        #expect(policy.delay(attempt: 10, random: { 0 }) == .seconds(30))
        #expect(policy.delay(attempt: .max, random: { 0 }) == .seconds(30))
    }

    @Test func jitterShortensByAtMostTwentyPercent() {
        let d = policy.delay(attempt: 2, random: { 0.999_999 })
        #expect(d > .milliseconds(1_600) && d <= .milliseconds(2_000))
    }
}

@Suite("ReconnectingStream + droppingStale")
struct ReconnectingTests {
    /// Each connect() call plays the next script step.
    final class Script: @unchecked Sendable {
        enum Step { case values([Int]), fail, finish }
        private var steps: [Step]
        private let lock = NSLock()
        private(set) var connects = 0
        struct Disconnected: Error {}

        init(_ steps: [Step]) { self.steps = steps }

        func connect() -> AsyncThrowingStream<Tick, any Error> {
            let step: Step = lock.withLock {
                connects += 1
                return steps.isEmpty ? .finish : steps.removeFirst()
            }
            return AsyncThrowingStream { c in
                switch step {
                case .values(let seqs):
                    for s in seqs { c.yield(Tick(symbol: "A", price: s, seq: s)) }
                    c.finish(throwing: Disconnected())
                case .fail: c.finish(throwing: Disconnected())
                case .finish: c.finish()
                }
            }
        }
    }

    @Test("reconnects after drops, and replayed messages are dropped")
    func reconnectsAndDeduplicates() async throws {
        let script = Script([.values([1, 2, 3]), .fail, .values([2, 3, 4, 5]), .finish])
        let stream = ReconnectingStream(clock: ImmediateClock()) { script.connect() }
            .droppingStale(by: \.symbol, version: \.seq)

        var seqs: [Int] = []
        for try await tick in stream { seqs.append(tick.seq) }

        #expect(seqs == [1, 2, 3, 4, 5])
        #expect(script.connects == 4)
    }

    @Test("gives up after maxAttempts consecutive failures")
    func givesUp() async {
        let script = Script([.fail, .fail, .fail, .fail])
        let stream = ReconnectingStream(clock: ImmediateClock(), maxAttempts: 2) { script.connect() }

        await #expect(throws: Script.Disconnected.self) {
            for try await _ in stream {}
        }
        #expect(script.connects == 3)
    }
}
