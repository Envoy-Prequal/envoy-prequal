function ramWork(duration: number): void {
  if (duration <= 0) return;
  const end = Date.now() + duration;
  const size = 10 * 1024 * 1024; // 10 MiB
  const array = new Uint8Array(size);
  while (Date.now() < end) {
    const index = Math.floor(Math.random() * size);
    array[index] = (array[index] + 1) % 256;
  }
}

export default ramWork;
