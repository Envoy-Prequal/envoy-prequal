function hashCalculations(count: number): number | undefined {
  if (count <= 0) return;
  let x = 0;
  for (let i = 0; i < count; i++) {
    x = ((x ^ Math.imul(x | 1, 0x85ebca6b)) >>> 0) + 1;
  }
  return x;
}

export default hashCalculations;