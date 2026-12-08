// Copyright (c) 2025 Cloudflare, Inc.
// Licensed under the MIT license found in the LICENSE.txt file or at:
//     https://opensource.org/license/mit

// Common RPC interfaces / implementations used in several tests.

import { RpcStub, RpcTarget, upgradeWebSocketResponse, WebSocketPair } from '../src/index.js';

export class Counter extends RpcTarget {
  constructor(private i: number = 0) {
    super();
  }

  increment(amount: number = 1): number {
    this.i += amount;
    return this.i;
  }

  get value() {
    return this.i;
  }
}

// Distinct function so we can search for it in the stack trace.
function throwErrorImpl(): never {
  throw new RangeError("test error");
}

class Servos extends RpcTarget {
  move({ yaw, pitch }: { yaw: number; pitch: number }) {
    return { yaw, pitch };
  }
}

export class TestTarget extends RpcTarget {
  get servos() {
    return new Servos();
  }

  square(i: number) {
    return i * i;
  }

  callSquare(self: RpcStub<TestTarget>, i: number) {
    return { result: self.square(i) };
  }

  async callFunction(func: RpcStub<(i: number) => Promise<number>>, i: number) {
    return { result: await func(i) };
  }

  throwError() {
    throwErrorImpl();
  }

  makeCounter(i: number) {
    return new Counter(i);
  }

  async makeDeferredCounter(i: number) {
    await new Promise(resolve => setTimeout(resolve, 0));
    return new Counter(i);
  }

  makeValue(i: number) {
    return { value: i };
  }

  incrementCounter(c: RpcStub<Counter>, i: number = 1) {
    return c.increment(i);
  }

  generateFibonacci(length: number) {
    let result = [0, 1];
    if (length <= result.length) return result.slice(0, length);

    while (result.length < length) {
      let next = result[result.length - 1] + result[result.length - 2];
      result.push(next);
    }

    return result;
  }

  getBytes() {
    return Uint8Array.from([0, 1, 2, 127, 128, 254, 255]);
  }

  getLargeBytes(length: number) {
    return Uint8Array.from({ length }, (_, index) => index % 251);
  }

  renderOnScreen({ url }: { url: string }) {
    return url === "https://example.com/snowman-\u2603?q=\"quoted\"";
  }

  returnNull() { return null; }
  returnUndefined() { return undefined; }
  returnNumber(i: number) { return i; }

  async echoBlob(blob: Blob): Promise<Blob> {
    let bytes = await blob.arrayBuffer();
    return new Blob([bytes], {type: blob.type});
  }
}

// A provider that IS the WebSocket endpoint: it answers an upgrade with one half of a
// WebSocketPair and speaks through the other. This exact class runs under both Node
// (websocket-tunnel.test.ts, over the pure-JS pair) and workerd (workerd.test.ts, over the
// native pair) -- a tripwire against semantic drift between the two WebSocketPair
// implementations.
export class DeviceEchoTarget extends RpcTarget {
  openDeviceEcho(): Response {
    let pair = new WebSocketPair();
    pair[1].accept();
    pair[1].addEventListener("message", event => pair[1].send(`device-echo:${event.data}`));
    return upgradeWebSocketResponse(pair[0]);
  }
}
