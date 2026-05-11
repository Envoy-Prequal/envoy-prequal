import hashCalculations from './work/hash_calculations';
import randomArrayAccesses from './work/random_array_accesses';
import databaseQueries from './work/database_queries';
import ioOperations from './work/io_operations';

type WorkMessage = {
  hashCalculations: number;
  ioOperations: number;
  randomArrayAccesses: number;
  databaseQueries: number;
};

export async function runWork(message: WorkMessage): Promise<void> {
  hashCalculations(message.hashCalculations);
  ioOperations(message.ioOperations);
  randomArrayAccesses(message.randomArrayAccesses);
  databaseQueries(message.databaseQueries);
}
