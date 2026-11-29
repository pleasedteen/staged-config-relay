/**
 * Deterministic, seedable pseudo-random generator (mulberry32).
 * The whole fixture set is derived from a fixed integer seed so every
 * verification run produces byte-identical initial configs and scenarios.
 */
export class Rng {
  private state: number;

  constructor(seed: number) {
    // Force into uint32 range.
    this.state = seed >>> 0;
  }

  /** Float in [0, 1). */
  next(): number {
    this.state = (this.state + 0x6d2b79f5) >>> 0;
    let t = this.state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }

  /** Integer in [min, max]. */
  int(min: number, max: number): number {
    return min + Math.floor(this.next() * (max - min + 1));
  }

  /**
   * Incompressible random bytes. Crypto would also work but mulberry32 keeps
   * the fixture fully seed-derived and reproducible across machines.
   */
  bytes(length: number): Buffer {
    const buf = Buffer.alloc(length);
    for (let i = 0; i < length; i += 4) {
      this.state = (this.state + 0x6d2b79f5) >>> 0;
      let t = this.state;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      const v = (t ^ (t >>> 14)) >>> 0;
      buf.writeUInt32LE(v, i);
    }
    return buf.subarray(0, length);
  }

  /** Base64 random blob of exactly `encodedLength` characters. */
  base64Blob(encodedLength: number): string {
    const rawLen = Math.ceil((encodedLength * 3) / 4);
    let s = this.bytes(rawLen).toString('base64');
    if (s.length > encodedLength) s = s.slice(0, encodedLength);
    return s;
  }
}
