import type { FastifyInstance } from 'fastify';
import type { GnucashWriter } from '../db/gnucash.js';
import type { IncomingTx, TxQueue } from '../db/queue.js';
import { healthRoutes } from './health.js';

export function registerApiRoutes(
    fastify: FastifyInstance,
    queue: TxQueue,
    writer: GnucashWriter
) {
    fastify.register(
        async function apiRoutes(app) {
            // Exposes GET /api/health (with queue stats & active_dbs)
            await app.register(healthRoutes, { queue, writer });

            // Exposes POST /api/transactions
            app.post<{ Body: { transactions: IncomingTx[] } }>(
                '/transactions',
                {
                    schema: {
                        body: {
                            type: 'object',
                            required: ['transactions'],
                            properties: {
                                transactions: {
                                    type: 'array',
                                    items: {
                                        type: 'object',
                                        required: ['external_id', 'db', 'account', 'date', 'description', 'amount'],
                                        properties: {
                                            external_id: { type: 'string', minLength: 1 },
                                            db: { type: 'string', minLength: 1 },
                                            account: { type: 'string', minLength: 1 },
                                            date: { type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$' },
                                            description: { type: 'string' },
                                            amount: { type: 'number' },
                                        },
                                    },
                                },
                            },
                        },
                    },
                },
                async (req, reply) => {
                    await queue.enqueueBatch(req.body.transactions);
                    const result = await writer.flush(queue);
                    return reply.code(result.queued > 0 ? 202 : 200).send(result);
                }
            );
        },
        { prefix: '/api' }
    );
}
