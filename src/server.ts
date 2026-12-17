import Fastify from 'fastify';
import { runMigrations } from './db/migrate.js';
import { GnucashWriter } from './db/gnucash.js';
import { TxQueue } from './db/queue.js';
import { registerApiRoutes } from './routes/api.js';

const fastify = Fastify({ logger: true });

const queue = new TxQueue(process.env.DATABASE_URL!);
const writer = new GnucashWriter({
  host: process.env.PGHOST ?? '127.0.0.1',
  port: Number(process.env.PGPORT ?? 5432),
  user: process.env.PGUSER!,
  password: process.env.PGPASSWORD!,
});

let flushTimer: NodeJS.Timeout | undefined;

// Register all API routes (/api/health, /api/transactions, /api/status)
registerApiRoutes(fastify, queue, writer);

fastify.addHook('onReady', () => {
  const FLUSH_INTERVAL_MS = Number(process.env.FLUSH_INTERVAL_MINUTES ?? 30) * 60 * 1000;

  writer.flush(queue).catch((err) => fastify.log.error(err, 'Initial GnuCash flush failed'));

  flushTimer = setInterval(() => {
    writer.flush(queue).catch((err) => fastify.log.error(err, 'Scheduled GnuCash flush failed'));
  }, FLUSH_INTERVAL_MS);
});

fastify.addHook('onClose', async () => {
  if (flushTimer) {
    clearInterval(flushTimer);
  }
  await queue.close();
  await writer.close();
});

const closeGracefully = async (signal: string) => {
  fastify.log.info(`Received ${signal}, closing server...`);
  await fastify.close();
  process.exit(0);
};

process.on('SIGINT', () => closeGracefully('SIGINT'));
process.on('SIGTERM', () => closeGracefully('SIGTERM'));

async function start() {
  try {
    fastify.log.info('Checking database migrations...');
    await runMigrations();
    fastify.log.info('Database schema is up to date.');

    const port = Number(process.env.PORT) || 8001;
    const host = process.env.HOST || '127.0.0.1';
    await fastify.listen({ port, host });
  } catch (err) {
    fastify.log.error(err, 'Startup failed');
    process.exit(1);
  }
}

start();
