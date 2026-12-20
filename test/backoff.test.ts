import { describe, expect, it } from "vitest";
import { exponentialBackoff } from "../src/index.js";

describe("exponentialBackoff", () => {
  it("doubles the delay per attempt by default", () => {
    const backoff = exponentialBackoff();
    expect([1, 2, 3, 4].map(backoff)).toEqual([1000, 2000, 4000, 8000]);
  });

  it("uses the given base and factor", () => {
    const backoff = exponentialBackoff({ baseMs: 100, factor: 3 });
    expect([1, 2, 3].map(backoff)).toEqual([100, 300, 900]);
  });

  it("caps the delay at maxMs", () => {
    const backoff = exponentialBackoff({ baseMs: 1000, maxMs: 5000 });
    expect(backoff(3)).toBe(4000);
    expect(backoff(4)).toBe(5000);
    expect(backoff(50)).toBe(5000);
  });

  it("treats attempts below 1 like the first attempt", () => {
    expect(exponentialBackoff({ baseMs: 100 })(0)).toBe(100);
  });

  it("with full jitter, picks a delay between 0 and the exponential value", () => {
    const half = exponentialBackoff({ baseMs: 1000, jitter: "full", random: () => 0.5 });
    expect(half(1)).toBe(500);
    expect(half(3)).toBe(2000);

    const lowest = exponentialBackoff({ baseMs: 1000, jitter: "full", random: () => 0 });
    expect(lowest(5)).toBe(0);
  });

  it("rejects options that make no sense", () => {
    expect(() => exponentialBackoff({ baseMs: -1 })).toThrow(RangeError);
    expect(() => exponentialBackoff({ factor: 0.5 })).toThrow(RangeError);
    expect(() => exponentialBackoff({ maxMs: -1 })).toThrow(RangeError);
  });
});
