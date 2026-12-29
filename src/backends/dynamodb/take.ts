export async function take<T>({ from, count }: { from: AsyncIterator<T>; count: number }): Promise<T[]> {
  const taken: T[] = [];
  while (taken.length < count) {
    const next = await from.next();
    if (next.done) break;
    taken.push(next.value);
  }
  return taken;
}
