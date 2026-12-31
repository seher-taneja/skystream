const KEPT_SAMPLES = 8;

/**
 * How far this computer's clock is ahead of the server's, in ms. Without it, a clock that is two
 * seconds off would make every delay two seconds wrong.
 *
 * The idea is NTP's: a ping leaves the server at S and arrives here at B. Half the round trip was
 * spent on the way, so offset = B - S - roundTrip / 2. The server learns the round trip only from
 * our answer, so it tells us with the next ping. Of the last samples the one with the shortest
 * round trip is used, because it leaves the least room for error.
 */
export class ServerClock {
  private waiting: number | null = null; // B - S of the last ping, until its round trip is known
  private samples: { offset: number; roundTrip: number }[] = [];
  private rough: number | null = null;

  /** Any message with a server time gives a rough offset, good enough to show ages in seconds. */
  onServerTime(serverTime: string, now: number): void {
    this.rough = now - Date.parse(serverTime);
  }

  onPing(serverTime: string, lastRoundTripMs: number | undefined, now: number): void {
    if (this.waiting !== null && lastRoundTripMs !== undefined) {
      this.samples.push({ offset: this.waiting - lastRoundTripMs / 2, roundTrip: lastRoundTripMs });
      this.samples = this.samples.slice(-KEPT_SAMPLES);
    }
    this.waiting = now - Date.parse(serverTime);
  }

  /** A new connection must not pair its first round trip with a ping of the old one. */
  onDisconnect(): void {
    this.waiting = null;
  }

  /** Null until two pings have arrived. */
  preciseOffset(): number | null {
    if (this.samples.length === 0) return null;
    return this.samples.reduce((best, s) => (s.roundTrip < best.roundTrip ? s : best)).offset;
  }

  /** The server's time now, in ms, as well as we know it. */
  serverNow(now: number = Date.now()): number {
    return now - (this.preciseOffset() ?? this.rough ?? 0);
  }
}
