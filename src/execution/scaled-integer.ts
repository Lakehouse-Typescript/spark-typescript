/** Format a scaled integer without insignificant fractional zeroes. */
export function canonicalScaledInteger(coefficient: bigint, scale: number): string {
  const negative = coefficient < 0n;
  const digits = (negative ? -coefficient : coefficient).toString();
  if (scale === 0 || coefficient === 0n) return coefficient.toString();
  const padded = digits.padStart(scale + 1, '0');
  const split = padded.length - scale;
  let end = padded.length;
  while (end > split && padded.charCodeAt(end - 1) === 48) end--;
  const magnitude = end === split
    ? padded.slice(0, split)
    : padded.slice(0, split) + '.' + padded.slice(split, end);
  return negative ? '-' + magnitude : magnitude;
}
