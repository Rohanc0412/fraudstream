import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { openDecisionStream } from "@/api/decisions";

class FakeEventSource {
  static readonly CLOSED = 2;
  static opened: FakeEventSource[] = [];
  readyState = 1;
  onerror?: () => void;
  close = vi.fn();
  readonly url: string;
  readonly options: EventSourceInit;

  constructor(url: string, options: EventSourceInit) {
    this.url = url;
    this.options = options;
    FakeEventSource.opened.push(this);
  }

  fail(readyState: number) {
    this.readyState = readyState;
    this.onerror?.();
  }
}

beforeEach(() => {
  vi.useFakeTimers();
  FakeEventSource.opened = [];
  vi.stubGlobal("EventSource", FakeEventSource);
});

afterEach(() => {
  vi.useRealTimers();
});

function openStream() {
  const close = openDecisionStream({ onDecision: vi.fn(), onStateChange: vi.fn() });
  const [source] = FakeEventSource.opened;
  if (!source) {
    throw new Error("no connection was opened");
  }
  return { close, source };
}

it("sends the session cookie", () => {
  const { source } = openStream();
  expect(source.url).toBe("/api/stream/decisions");
  expect(source.options.withCredentials).toBe(true);
});

it("connects again after an error status", () => {
  openStream().source.fail(FakeEventSource.CLOSED);
  vi.runAllTimers();
  expect(FakeEventSource.opened).toHaveLength(2);
});

it("leaves other interruptions to the browser", () => {
  openStream().source.fail(0);
  vi.runAllTimers();
  expect(FakeEventSource.opened).toHaveLength(1);
});

it("does not connect again once it is closed", () => {
  const { close, source } = openStream();
  source.fail(FakeEventSource.CLOSED);
  close();
  vi.runAllTimers();
  expect(FakeEventSource.opened).toHaveLength(1);
});
