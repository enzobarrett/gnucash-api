import type { FastifyInstance } from 'fastify';
import type { GnucashWriter } from '../db/gnucash.js';
import type { TxQueue } from '../db/queue.js';

export async function healthRoutes(
    fastify: FastifyInstance,
    opts: { queue: TxQueue; writer: GnucashWriter }
) {
  fastify.get('/health', async () => {
    const [pending_count, locked_dbs] = await Promise.all([
      opts.queue.getPendingCount(),
      opts.writer.getLockedDatabases(opts.queue),
    ]);

    return {
      status: 'ok',
      uptime: process.uptime(),
      timestamp: new Date().toISOString(),
      pending_count,
      locked_dbs,
    };
  });
}
