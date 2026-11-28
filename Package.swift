// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "swift-coalescing-stream",
    platforms: [.iOS(.v16), .macOS(.v13), .tvOS(.v16), .watchOS(.v9), .visionOS(.v1)],
    products: [
        .library(name: "CoalescingStream", targets: ["CoalescingStream"]),
    ],
    targets: [
        .target(name: "CoalescingStream"),
        .testTarget(name: "CoalescingStreamTests", dependencies: ["CoalescingStream"]),
        // Compiled in CI so the README example never rots. Not a product.
        .target(
            name: "WatchlistExample",
            dependencies: ["CoalescingStream"],
            path: "Examples/Watchlist"
        ),
    ]
)
