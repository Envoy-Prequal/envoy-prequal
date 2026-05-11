function cpuWork(duration: number): number | undefined {
  if (duration <= 0) return;
  const end = Date.now() + duration;
  let x = 0;
  while (Date.now() < end) {
    x = ((x ^ Math.imul(x | 1, 0x85ebca6b)) >>> 0) + 1;
  }
  return x;
}

export default cpuWork;
