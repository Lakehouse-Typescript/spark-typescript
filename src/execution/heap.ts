/** Insert a ranked entry into a max heap. */
export function pushRanked<T extends object>(
  heap: T[],
  entry: T,
  compareRows: (left: T, right: T) => number,
): void {
  let index = heap.length;
  heap.push(entry);
  while (index > 0) {
    const parent = Math.floor((index - 1) / 2);
    const previous = heap[parent]!;
    if (compareRows(previous, entry) >= 0) {
      break;
    }
    heap[index] = previous;
    index = parent;
  }
  heap[index] = entry;
}

/** Replace the root with a better entry and restore heap order. */
export function replaceWorst<T extends object>(
  heap: T[],
  entry: T,
  compareRows: (left: T, right: T) => number,
): void {
  let index = 0;
  for (;;) {
    const left = index * 2 + 1;
    const first = heap[left];
    if (!first) {
      break;
    }
    const second = heap[left + 1];
    const useSecond = second && compareRows(first, second) < 0;
    const child = useSecond ? second : first;
    if (compareRows(entry, child) >= 0) {
      break;
    }
    heap[index] = child;
    index = useSecond ? left + 1 : left;
  }
  heap[index] = entry;
}
