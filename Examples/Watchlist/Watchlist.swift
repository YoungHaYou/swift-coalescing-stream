import CoalescingStream
import SwiftUI

// A live watchlist that receives hundreds of ticks per second
// but redraws at most 10 times per second.

struct Quote: Sendable, Identifiable {
    var id: String { symbol }
    let symbol: String
    let price: Decimal
    let sequence: Int
}

@available(iOS 17, macOS 14, tvOS 17, watchOS 10, visionOS 1, *)
@MainActor
@Observable
final class WatchlistModel {
    private(set) var rows: [Quote]
    private(set) var receivedTicks = 0
    private(set) var redraws = 0
    private let connect: @Sendable () -> AsyncThrowingStream<Quote, any Error>

    init(symbols: [String], connect: @escaping @Sendable () -> AsyncThrowingStream<Quote, any Error>) {
        rows = symbols.map { Quote(symbol: $0, price: 0, sequence: 0) }
        self.connect = connect
    }

    /// Call from `.task { await model.run() }` — leaving the screen cancels everything down to the socket.
    func run() async {
        let quotes = ReconnectingStream(connect: connect)              // reconnect with backoff + jitter
            .droppingStale(by: \.symbol, version: \.sequence)          // ignore replays after reconnect
            .coalesced(by: \.symbol, every: .milliseconds(100))        // ≤ 10 UI updates per second

        do {
            for try await batch in quotes {
                apply(batch)
            }
        } catch {
            // retries exhausted: show a "disconnected" banner in a real app
        }
    }

    private func apply(_ batch: Batch<Quote>) {
        for quote in batch.elements {
            if let index = rows.firstIndex(where: { $0.symbol == quote.symbol }) {
                rows[index] = quote
            }
        }
        receivedTicks += batch.received
        redraws += 1
    }
}

@available(iOS 17, macOS 14, tvOS 17, watchOS 10, visionOS 1, *)
struct WatchlistView: View {
    @State var model: WatchlistModel

    var body: some View {
        List(model.rows) { quote in
            HStack {
                Text(quote.symbol).font(.headline)
                Spacer()
                Text(quote.price, format: .number).monospacedDigit()
            }
        }
        .safeAreaInset(edge: .bottom) {
            Text("\(model.receivedTicks) ticks → \(model.redraws) redraws")
                .font(.caption.monospacedDigit())
                .foregroundStyle(.secondary)
        }
        .task { await model.run() }
    }
}
