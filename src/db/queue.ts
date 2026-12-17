import { Pool } from 'pg';

export interface IncomingTx {
    external_id: string;
    db: string;
    account: string;
    date: string;
    description: string;
    amount: number;
}

export interface QueuedTx {
    external_id: string;
    db_name: string;
    account_path: string;
    tx_date: string;
    description: string;
    amount_cents: string; // pg returns BIGINT as string
}

export class TxQueue {
    private pool: Pool;

    constructor(connectionString: string) {
        this.pool = new Pool({ connectionString });
    }

    async enqueueBatch(transactions: IncomingTx[]): Promise<void> {
        if (transactions.length === 0) return;

        const client = await this.pool.connect();
        try {
            await client.query('BEGIN');
            for (const tx of transactions) {
                await client.query(
                    `INSERT INTO tx_queue (
            external_id, db_name, account_path, tx_date, description, amount_cents
          ) VALUES ($1, $2, $3, $4, $5, $6)
          ON CONFLICT (external_id) DO NOTHING`,
                    [
                        tx.external_id,
                        tx.db,
                        tx.account,
                        tx.date,
                        tx.description,
                        Math.round(tx.amount * 100),
                    ]
                );
            }
            await client.query('COMMIT');
        } catch (err) {
            await client.query('ROLLBACK');
            throw err;
        } finally {
            client.release();
        }
    }

    async getPending(): Promise<QueuedTx[]> {
        const { rows } = await this.pool.query<QueuedTx>(
            `SELECT external_id, db_name, account_path, tx_date, description, amount_cents
       FROM tx_queue
       WHERE synced = FALSE
       ORDER BY tx_date ASC, created_at ASC`
        );
        return rows;
    }

    async markSynced(externalIds: string[]): Promise<void> {
        if (externalIds.length === 0) return;
        await this.pool.query(
            `UPDATE tx_queue
       SET synced = TRUE, synced_at = NOW()
       WHERE external_id = ANY($1::text[])`,
            [externalIds]
        );
    }

    async getPendingCount(): Promise<number> {
        const { rows } = await this.pool.query<{ pending_count: string }>(
            'SELECT COUNT(*)::text AS pending_count FROM tx_queue WHERE synced = FALSE'
        );
        return Number(rows[0]?.pending_count ?? 0);
    }

    async close(): Promise<void> {
        await this.pool.end();
    }

    // Add to TxQueue in src/db/queue.ts
    async getDistinctDatabases(): Promise<string[]> {
        const { rows } = await this.pool.query<{ db_name: string }>(
            'SELECT DISTINCT db_name FROM tx_queue ORDER BY db_name ASC'
        );
        return rows.map((r) => r.db_name);
    }

}
