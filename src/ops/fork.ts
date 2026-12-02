import { END, Pending, whenSettled, type Item, type Pulled, type Source } from '../core/pull.ts';

interface Branch<T> {
  queue: Item<T>[];
  waiting: Pending<T> | undefined;
  wants: boolean; // asked for an item it has not received yet (forks only)
}

/**
 * Shares one upstream source between forks and observers.
 *
 * - A fork applies backpressure: upstream is pulled only when every fork has asked for
 *   its next item, so the slowest fork sets the pace.
 * - An observer never holds upstream back: it gets a copy of every item, buffered.
 *
 * A branch added after items have flowed sees only the items after it joined; branches
 * added in the same synchronous block as the first read all see everything.
 */
export class Hub<T> {
  readonly #up: Source<T>;
  // Copy-on-write (branches join and leave rarely), so iterating one is a free snapshot.
  #forks: Branch<T>[] = [];
  #observers: Branch<T>[] = [];
  #wanting = 0; // forks whose `wants` is set
  #pulling = false;
  #done = false;
  #started = false;
  #starting = false;

  constructor(up: Source<T>) {
    this.#up = up;
  }

  fork(): Source<T> {
    const branch = this.#branch();
    this.#forks = [...this.#forks, branch];
    return {
      pull: () => this.#pullFork(branch),
      cancel: () => this.#remove(branch, this.#forks),
    };
  }

  observe(): Source<T> {
    const branch = this.#branch();
    this.#observers = [...this.#observers, branch];
    return {
      pull: () => {
        if (branch.queue.length > 0) return branch.queue.shift() as Item<T>;
        if (this.#done) return END;
        return (branch.waiting = new Pending<T>());
      },
      cancel: () => this.#remove(branch, this.#observers),
    };
  }

  #branch(): Branch<T> {
    return { queue: this.#done ? [END] : [], waiting: undefined, wants: false };
  }

  #pullFork(branch: Branch<T>): Pulled<T> {
    if (branch.queue.length > 0) return branch.queue.shift() as Item<T>;
    if (this.#done) return END;
    // Not already wanting: a fork does not pull again while its last read is pending.
    branch.wants = true;
    this.#wanting++;
    this.#advance();
    if (branch.queue.length > 0) return branch.queue.shift() as Item<T>;
    return (branch.waiting = new Pending<T>());
  }

  /**
   * Pull upstream while every fork wants an item. The very first pull waits a microtask,
   * so every fork created in the same synchronous block (e.g. in one `Promise.all`) joins
   * before any value flows.
   */
  #advance(): void {
    if (!this.#started) {
      if (!this.#starting) {
        this.#starting = true;
        queueMicrotask(() => {
          this.#started = true;
          this.#advance();
        });
      }
      return;
    }
    while (!this.#pulling && !this.#done && this.#forks.length > 0 && this.#wanting === this.#forks.length) {
      const item = this.#up.pull();
      if (item instanceof Pending) {
        this.#pulling = true;
        whenSettled(item, (settled) => {
          this.#pulling = false;
          this.#distribute(settled);
        });
        return;
      }
      this.#distribute(item);
    }
  }

  /** Hand `item` to every branch, then wake the branches that are waiting for it. */
  #distribute(item: Item<T>): void {
    if (item === END) this.#done = true;
    // Snapshots (the lists are copy-on-write): waking a branch runs its consumer, which may
    // add or remove branches. Every branch gets the item before any consumer runs.
    const forks = this.#forks;
    const observers = this.#observers;
    this.#wanting = 0;
    // Queue first, then wake from the queue: a woken consumer may pull again and so
    // distribute the next item before the later branches have been woken.
    for (const b of forks) {
      b.wants = false;
      b.queue.push(item);
    }
    for (const b of observers) b.queue.push(item);
    this.#wake(forks);
    this.#wake(observers);
  }

  /** Settle each waiting branch with its next queued item. */
  #wake(branches: Branch<T>[]): void {
    for (const b of branches) {
      const waiting = b.waiting;
      if (!waiting) continue;
      b.waiting = undefined;
      waiting.settle(b.queue.shift() as Item<T>);
    }
  }

  #remove(branch: Branch<T>, list: Branch<T>[]): void {
    const i = list.indexOf(branch);
    if (i < 0) return;
    const rest = list.toSpliced(i, 1);
    // A cancelled branch only ever ends: settle a read it was waiting on, and end any later one.
    branch.queue = [END];
    const waiting = branch.waiting;
    branch.waiting = undefined;
    if (branch.wants) this.#wanting--;
    branch.wants = false;
    if (list === this.#observers) {
      this.#observers = rest;
      waiting?.settle(END);
      return;
    }
    this.#forks = rest;
    waiting?.settle(END);
    if (this.#done) return;
    if (this.#forks.length === 0) {
      // Nobody is driving the source any more: stop it, and end the observers.
      this.#up.cancel();
      this.#distribute(END);
    } else {
      this.#advance(); // the remaining forks may all be waiting on the one that left
    }
  }
}
