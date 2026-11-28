# CoalescingStream

**실시간 데이터를 SwiftUI 로 그릴 때 메인 스레드가 잠기지 않게 하는 작은 도구 세 가지.**
화면이 다시 그릴 수 있는 것보다 빠르게 바뀌는 데이터(시세, 센서, 접속 상태, 업로드 진행률)에 씁니다.

[English README](README.md)

```swift
let quotes = ReconnectingStream { socket.connect(symbols) }    // 백오프 + 지터로 재연결
    .droppingStale(by: \.symbol, version: \.sequence)          // 재연결 뒤 다시 온 지난 시세 버리기
    .coalesced(by: \.symbol, every: .milliseconds(100))        // 화면 반영은 초당 최대 10번

for try await batch in quotes {
    state.apply(batch.elements)
}
```

## 왜 만들었나

증권 앱의 관심 종목 화면에는 초당 수백 건의 체결이 들어옵니다. 체결마다 `@Observable` 모델을 고치면 SwiftUI 가 매번 다시 계산해서 스크롤이 끊기고 배터리가 닳습니다. 사람 눈은 초당 몇 번 이상의 변화를 구분하지 못하는데도 그렇습니다.

| 문제 | 도구 |
|---|---|
| 데이터가 화면보다 빠르다 | `coalesced(by:every:)` — 키별 마지막 값만 남겨 일정 간격으로 한 번에 내보냄 |
| 연결이 끊기면 모든 기기가 같은 순간에 다시 붙는다 | `ReconnectingStream` — 지수 백오프, 상한, 지터. 메시지를 받으면 시도 횟수 초기화 |
| 재연결 직후 서버가 지난 메시지를 다시 보내거나 순서가 뒤집힌다 | `droppingStale(by:version:)` — 이미 받은 것보다 오래된 값은 버림 |

포함된 테스트에서 **종목 3개의 체결 3,000건이 몇 개의 묶음으로 줄고, 종목마다 마지막 가격은 그대로 남습니다.**

## 설치

```swift
.package(url: "https://github.com/YoungHaYou/swift-coalescing-stream", from: "0.1.0")
```

## 설계

- **핵심은 값 타입.** [`LatestBuffer`](Sources/CoalescingStream/LatestBuffer.swift) 는 동시성도 시간도 없어서 동기 테스트로 검증합니다.
- **시간은 주입.** 시간을 쓰는 API 는 모두 `Clock` 을 받습니다. 테스트는 기다리지 않는 시계로 30초 백오프를 즉시 검증합니다.
- **수명은 소비자를 따른다.** 화면의 `.task` 가 취소되면 연산자마다 `onTermination` 에서 위쪽을 취소해 소켓까지 끊깁니다.
- **의존성 없음, Swift 6 strict concurrency, iOS 16+.**

사용법과 예제는 [English README](README.md#usage) 에 있습니다.
