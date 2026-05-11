import cpuWork from './work/cpu';
import ramWork from './work/ram';
import cpuRamWork from './work/cpu_ram';
import ioWork from './work/io';

type WorkMessage = {
  type: string;
  duration: number;
};

const workByType = {
  cpu: cpuWork,
  ram: ramWork,
  cpu_ram: cpuRamWork,
  io: ioWork
};

export async function runWork(message: WorkMessage): Promise<void> {
  const work = workByType[message.type as keyof typeof workByType] ?? cpuWork;
  await Promise.resolve(work(message.duration));
}
