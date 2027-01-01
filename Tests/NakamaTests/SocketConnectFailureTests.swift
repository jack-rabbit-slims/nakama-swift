import XCTest
@testable import Nakama

/// A connect that fails is reported when it fails. Needs no server.
final class SocketConnectFailureTests: XCTestCase {
    func testRefusedConnectionReportsItsErrorAtOnce() {
        let adapter = SocketAdapter(logger: nil)
        let failed = expectation(description: "onError")
        adapter.onError = { _ in failed.fulfill() }
        adapter.onConnect = { XCTFail("nothing listens on port 1") }

        adapter.connect(url: URL(string: "ws://127.0.0.1:1/ws")!)

        wait(for: [failed], timeout: 3)
        XCTAssertFalse(adapter.isConnecting)
    }

    func testDisconnectBeforeTheConnectionOpensIsNotAFailure() {
        let adapter = SocketAdapter(logger: nil)
        let failed = expectation(description: "onError")
        failed.isInverted = true
        adapter.onError = { _ in failed.fulfill() }

        // TEST-NET-1: never answers.
        adapter.connect(url: URL(string: "ws://192.0.2.1:81/ws")!)
        adapter.disconnect()

        wait(for: [failed], timeout: 1)
        XCTAssertFalse(adapter.isConnecting)
    }
}
