import hashCalculations from './work/hash_calculations';
import randomArrayAccesses from './work/random_array_accesses';
import ioOperations from './work/io_operations';

type WorkMessage = {
  hashCalculations: number;
  ioOperations: number;
  randomArrayAccesses: number;
};

export async function runWork(message: WorkMessage): Promise<void> {
  hashCalculations(message.hashCalculations);
  ioOperations(message.ioOperations);
  randomArrayAccesses(message.randomArrayAccesses);
}
