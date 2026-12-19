import type { FastifyInstance } from 'fastify';
import type { GnucashWriter } from '../db/gnucash.js';
import type { IncomingTx, ModifyTx, TxQueue } from '../db/queue.js';
import { healthRoutes } from './health.js';

export function registerApiRoutes(
    fastify: FastifyInstance,
    queue: TxQueue,
    writer: GnucashWriter
) {
    fastify.register(
        async function apiRoutes(app) {
            await app.register(healthRoutes, { queue, writer });

            // 1. Insert new transactions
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
                    const invalidDbs = await writer.validateDatabases(
                        req.body.transactions.map((t) => t.db)
                    );
                    if (invalidDbs.length > 0) {
                        return reply.code(400).send({
                            error: `Unknown GnuCash database(s): ${invalidDbs.join(', ')}`,
                        });
                    }

                    await queue.enqueueBatch(req.body.transactions);
                    const result = await writer.flush(queue);
                    return reply.code(result.queued > 0 ? 202 : 200).send(result);
                }
            );

            // 2. Modify existing transactions (called only when amount changes)
            app.patch<{ Body: { transactions: ModifyTx[] } }>(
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
                                        required: ['external_id', 'amount'],
                                        properties: {
                                            external_id: { type: 'string', minLength: 1 },
                                            amount: { type: 'number' },
                                            date: { type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$' },
                                            description: { type: 'string' },
                                        },
                                    },
                                },
                            },
                        },
                    },
                },
                async (req, reply) => {
                    await queue.queueModifications(req.body.transactions);
                    const result = await writer.flush(queue);
                    return reply.code(result.queued > 0 ? 202 : 200).send(result);
                }
            );

            // 3. Delete removed transactions
            app.delete<{ Body: { external_ids: string[] } }>(
                '/transactions',
                {
                    schema: {
                        body: {
                            type: 'object',
                            required: ['external_ids'],
                            properties: {
                                external_ids: {
                                    type: 'array',
                                    items: { type: 'string', minLength: 1 },
                                },
                            },
                        },
                    },
                },
                async (req, reply) => {
                    await queue.queueRemovals(req.body.external_ids);
                    const result = await writer.flush(queue);
                    return reply.code(result.queued > 0 ? 202 : 200).send(result);
                }
            );
        },
        { prefix: '/api' }
    );
}
