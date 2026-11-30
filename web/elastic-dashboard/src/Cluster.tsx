export function change(before: number | null, after: number | null) {
  return before !== null && before > 0 && after !== null ? (after - before) / before * 100 : null;
}
