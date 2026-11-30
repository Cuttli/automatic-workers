// Both lanes share this index. Only the oldest job for a key enters a lane's
// ready queue. Set insertion order preserves FIFO across priority levels.
export class KeyQueue {
  private readonly groups = new Map<string, Set<() => void>>();

  has(key: string): boolean {
    return this.groups.has(key);
  }

  join(key: string, promote: () => void): () => void {
    let group = this.groups.get(key);

    if (!group) {
      group = new Set();
      this.groups.set(key, group);
    }

    group.add(promote);

    return () => {
      const first = group.values().next().value === promote;
      group.delete(promote);

      if (!group.size) this.groups.delete(key);
      else if (first) group.values().next().value!();
    };
  }
}
