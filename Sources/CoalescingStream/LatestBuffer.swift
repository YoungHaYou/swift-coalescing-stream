/// Keeps only the newest value per key, in first-seen order.
///
/// This is the pure core of ``AsyncSequence/coalesced(by:every:clock:)``:
/// no concurrency, no time, so it is trivial to test and reason about.
public struct LatestBuffer<Key: Hashable, Element> {
    private var values: [Key: Element] = [:]
    private var order: [Key] = []
    private let isNewer: (Element, Element) -> Bool

    /// Number of elements inserted since the last ``drain()``, including replaced ones.
    public private(set) var received = 0

    /// - Parameter isNewer: Returns `true` when the first element should replace the second.
    ///   Use it to drop late, out-of-order updates (e.g. compare sequence numbers).
    ///   Defaults to "the later insert always wins".
    public init(isNewer: @escaping (Element, Element) -> Bool = { _, _ in true }) {
        self.isNewer = isNewer
    }

    public var isEmpty: Bool { order.isEmpty }

    public mutating func insert(_ element: Element, for key: Key) {
        received += 1
        if let current = values[key] {
            guard isNewer(element, current) else { return }
        } else {
            order.append(key)
        }
        values[key] = element
    }

    /// Returns the buffered values in first-seen key order and empties the buffer.
    public mutating func drain() -> Batch<Element> {
        let batch = Batch(elements: order.map { values[$0]! }, received: received)
        values.removeAll(keepingCapacity: true)
        order.removeAll(keepingCapacity: true)
        received = 0
        return batch
    }
}

/// One emission of a coalesced stream.
public struct Batch<Element> {
    /// The newest value of every key that changed during the window.
    public let elements: [Element]
    /// How many upstream elements this batch replaces. `received - elements.count` updates were skipped.
    public let received: Int
}

extension Batch: Sendable where Element: Sendable {}
extension Batch: Equatable where Element: Equatable {}
