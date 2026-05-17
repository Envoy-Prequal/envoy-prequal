function randomArrayAccesses(count: number): void {
  if (count <= 0) return;
  const size = 10 * 1024 * 1024; // 10 MiB
  const array = new Uint8Array(size);
  for (let i = 0; i < count; i++) {
    const index = Math.floor(Math.random() * size);
    array[index] = (array[index] + 1) % 256;
  }
}

export default randomArrayAccesses;