import fs from 'fs';
import path from 'path';

const WORK_DIR = process.env.WORK_IO_DIR || '/tmp';
const WORK_FILE = path.join(WORK_DIR, 'io-work.txt');

function ioWork(duration: number): void {
	if (duration <= 0) return;
	const end = Date.now() + duration;
	while (Date.now() < end) {
		const payload = `ts=${Date.now()}\n`;
		fs.writeFileSync(WORK_FILE, payload, 'utf8');
		fs.readFileSync(WORK_FILE, 'utf8');
	}
}

export default ioWork;
