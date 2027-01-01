//
/*
 * Copyright 2021 The Nakama Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import Foundation
#if canImport(FoundationNetworking)
// URLSession and its WebSocket task live in FoundationNetworking off Apple platforms.
import FoundationNetworking
#endif
import NIO
import Logging

public protocol SocketAdapterProtocol {
    /**
     If set, notifies when the socket was connected.
     */
    var onConnect: (()->())? {get set}
    /**
     If set, notifies when socket was disconnected.
     */
    var onDisconnect: (() -> ())? {get set}
    /**
     If set, notifies when new binary data was received.
     */
    var onReceiveData: ((Data) -> ())? {get set}
    /**
     If set, notified when new text data was received.
     */
    var onReceiveText: ((String) -> ())? {get set}
    /**
     If set, notifies when a connection error has occured.
     */
    var onError: ((Error) -> ())? {get set}
    
    /// If the socket is connected.
    var isConnected: Bool { get }
    
    /// If the socket is connecting.
    var isConnecting: Bool { get }
    
    /**
     Connect to the given URL.
     - Parameter url: The URL to connect to.
     */
    func connect(url: URL)
    /**
     Disconnect from the socket.
     */
    func disconnect()
    /**
     Send data to the open socket.
     - Parameter data: Data to be sent down the socket.
     */
    func send(data: Data)
}

public final class SocketAdapter: NSObject, URLSessionWebSocketDelegate, SocketAdapterProtocol {
    public var onConnect: (() -> ())?
    public var onDisconnect: (() -> ())?
    public var onReceiveText: ((String) -> ())?
    public var onReceiveData: ((Data) -> ())?
    public var onError: ((Error) -> ())?
    
    let logger : Logger?
    var wsTask: URLSessionWebSocketTask?
    
    public var isConnected: Bool
    public var isConnecting: Bool
    
    init(logger: Logger?) {
        self.logger = logger
        self.isConnected = false
        self.isConnecting = false
    }
    
    #if canImport(FoundationNetworking)
    /// swift-corelibs-foundation makes and resumes a task with a `sync` onto one
    /// queue all URLSessions share, and libcurl holds that queue when a request
    /// ends while its host name is still being looked up: until the lookup
    /// returns, tens of seconds on a dead connection. So the task is only touched
    /// here, in call order, and the caller (often the main thread) never waits.
    private let taskQueue = DispatchQueue(label: "nakama.socket-adapter")
    #endif
    
    private func onTaskQueue(_ work: @escaping () -> Void) {
        #if canImport(FoundationNetworking)
        self.taskQueue.async(execute: work)
        #else
        work()
        #endif
    }
    
    public func connect(url: URL) {
        self.isConnecting = true
        onTaskQueue {
            let session = URLSession(configuration: .default, delegate: self, delegateQueue: OperationQueue())
            self.wsTask = session.webSocketTask(with: url)
            self.wsTask!.resume()
        }
    }
    
    public func disconnect() {
        self.isConnecting = false
        onTaskQueue {
            self.wsTask?.cancel(with: .goingAway, reason: nil)
        }
    }
    
    func ping() {
        if self.wsTask?.state != .running {
            return
        }
        
        self.wsTask?.sendPing { error in
        if let error = error {
            self.logger?.error("Couldn't send ping message: \(error)")
            // TODO handle error
        } else {
            DispatchQueue.global().asyncAfter(deadline: .now() + 5) {
                self.ping()
            }
        }
      }
    }
    
    func receive() {
        // try to receive is completed (cancelled) or is canceling then ignore
        if self.wsTask?.state == .completed || self.wsTask?.state == .canceling {
            return
        }
        
        self.wsTask?.receive { result in
        switch result {
        case .success(let message):
          switch message {
          case .data(let data):
            self.onReceiveData?(data)
          case .string(let text):
            self.onReceiveText?(text)
          default:
            self.logger?.warning("Received unknown message.")
          }
        case .failure(let error):
            self.onError?(error)
            self.logger?.error("Socket logger received error: \(error)")
            #if canImport(FoundationNetworking)
            // Nothing more arrives after a failed receive. The task here stays
            // `running` until the connection itself ends, so asking again would
            // fail again at once, in a loop, for as long as a dead link lasts.
            return
            #endif
        }
        
        self.receive()
      }
    }
    
    public func send(data: Data) {
        onTaskQueue {
            self.wsTask?.send(.data(data)) { (error: Error?) in
                if (error != nil) {
                    self.logger?.error("Failed to send message with error: \(error!)")
                    self.onError?(error!)
                }
            }
        }
    }
    
    public func urlSession(_ session: URLSession, webSocketTask: URLSessionWebSocketTask, didOpenWithProtocol protocol: String?) {
        logger?.debug("Socket connection opened successfully.")
        self.isConnected = true
        self.isConnecting = false
        self.onConnect?()
        self.receive()
        self.ping()
    }
    
    /// A connection that never opened (no route, no DNS answer, refused, a failed
    /// TLS handshake or upgrade) ends here and nowhere else. An open socket's
    /// end arrives through `receive` and `didCloseWith`.
    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard self.isConnecting else { return }
        self.isConnecting = false
        self.onError?(error ?? URLError(.badServerResponse))
    }
    
    public func urlSession(_ session: URLSession, webSocketTask: URLSessionWebSocketTask, didCloseWith closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?) {
        self.logger?.debug("Socket connection closed - code: \(closeCode) - reason: \(String(describing: reason))")
        self.isConnected = false
        self.isConnecting = false
        self.onDisconnect?()
    }
}

