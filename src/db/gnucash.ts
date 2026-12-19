import { randomUUID } from 'node:crypto';
import { Pool, type PoolClient } from 'pg';
import type { QueuedTx, TxQueue } from './queue.js';

export interface FlushResult {
    inserted: number;
    updated: number;
    removed: number;
    queued: number;
    locked_dbs: string[];
}

export class GnucashWriter {
    private pools = new Map<string, Pool>();

    constructor(
        private readonly baseConfig: {
            host: string;
            port: number;
            user: string;
            password: string;
        }
    ) {}

    private getPool(dbName: string): Pool {
        if (!/^[a-zA-Z0-9_-]+$/.test(dbName)) {
            throw new Error(`Invalid GnuCash database name: ${dbName}`);
        }
        let pool = this.pools.get(dbName);
        if (!pool) {
            pool = new Pool({ ...this.baseConfig, database: dbName });
            this.pools.set(dbName, pool);
        }
        return pool;
    }

    private async loadAccountMap(client: PoolClient): Promise<Map<string, string>> {
        const { rows } = await client.query<{
            guid: string;
            name: string;
            parent_guid: string | null;
            account_type: string;
        }>('SELECT guid, name, parent_guid, account_type FROM accounts');

        const byGuid = new Map(rows.map((r) => [r.guid, r]));
        const pathToGuid = new Map<string, string>();

        for (const row of rows) {
            if (row.account_type === 'ROOT') continue;
            const parts: string[] = [];
            let curr: typeof row | undefined = row;
            while (curr && curr.account_type !== 'ROOT') {
                parts.unshift(curr.name);
                curr = curr.parent_guid ? byGuid.get(curr.parent_guid) : undefined;
            }
            pathToGuid.set(parts.join(':'), row.guid);
        }
        return pathToGuid;
    }

    async flush(queue: TxQueue): Promise<FlushResult> {
        const pending = await queue.getPending();
        if (pending.length === 0) {
            return { inserted: 0, updated: 0, removed: 0, queued: 0, locked_dbs: [] };
        }

        const byDb = new Map<string, QueuedTx[]>();
        for (const row of pending) {
            const list = byDb.get(row.db_name) ?? [];
            list.push(row);
            byDb.set(row.db_name, list);
        }

        let totalInserted = 0;
        let totalUpdated = 0;
        let totalRemoved = 0;
        let totalQueued = 0;
        const lockedDbs: string[] = [];

        for (const [dbName, items] of byDb.entries()) {
            const client = await this.getPool(dbName).connect();

            try {
                const lockRes = await client.query<{ count: string }>(
                    'SELECT COUNT(*)::text AS count FROM gnclock'
                );
                if (Number(lockRes.rows[0].count) > 0) {
                    lockedDbs.push(dbName);
                    totalQueued += items.length;
                    continue;
                }

                const usdRes = await client.query<{ guid: string }>(
                    "SELECT guid FROM commodities WHERE mnemonic = 'USD' LIMIT 1"
                );
                const usdGuid = usdRes.rows[0]?.guid;
                if (!usdGuid) {
                    throw new Error(`USD commodity not found in ${dbName}`);
                }

                const accountMap = await this.loadAccountMap(client);
                const incomeGuid = accountMap.get('Income:Uncategorized');
                const expenseGuid = accountMap.get('Expenses:Uncategorized');
                if (!incomeGuid || !expenseGuid) {
                    throw new Error(`Missing Income:Uncategorized or Expenses:Uncategorized in ${dbName}`);
                }

                for (const tx of items) {
                    if (BigInt(tx.amount_cents) !== 0n && !accountMap.has(tx.account_path)) {
                        throw new Error(`Account "${tx.account_path}" not found in ${dbName}`);
                    }
                }

                const syncedEntries: Array<{ external_id: string; tx_guid: string | null }> = [];
                const deletedExternalIds: string[] = [];

                await client.query('BEGIN');
                try {
                    for (const tx of items) {
                        const amountCents = BigInt(tx.amount_cents);

                        // 1. Tombstone delete (previously synced, now amount_cents === 0)
                        if (amountCents === 0n && tx.gnucash_tx_guid) {
                            await client.query('DELETE FROM splits WHERE tx_guid = $1', [tx.gnucash_tx_guid]);
                            await client.query('DELETE FROM transactions WHERE guid = $1', [tx.gnucash_tx_guid]);
                            deletedExternalIds.push(tx.external_id);
                            totalRemoved++;
                            continue;
                        }

                        if (amountCents === 0n) {
                            syncedEntries.push({ external_id: tx.external_id, tx_guid: null });
                            continue;
                        }

                        const targetGuid = accountMap.get(tx.account_path)!;
                        const offsetGuid = amountCents > 0n ? incomeGuid : expenseGuid;

                        // 2. Update existing transaction in GnuCash
                        if (tx.gnucash_tx_guid) {
                            await client.query(
                                'UPDATE transactions SET post_date = $2::timestamp, description = $3 WHERE guid = $1',
                                [tx.gnucash_tx_guid, `${tx.tx_date} 10:59:00`, tx.description]
                            );
                            await client.query(
                                'UPDATE splits SET value_num = $3, quantity_num = $3 WHERE tx_guid = $1 AND account_guid = $2',
                                [tx.gnucash_tx_guid, targetGuid, amountCents.toString()]
                            );
                            await client.query(
                                'UPDATE splits SET value_num = $3, quantity_num = $3 WHERE tx_guid = $1 AND account_guid != $2',
                                [tx.gnucash_tx_guid, targetGuid, (-amountCents).toString()]
                            );

                            syncedEntries.push({ external_id: tx.external_id, tx_guid: tx.gnucash_tx_guid });
                            totalUpdated++;
                            continue;
                        }

                        // 3. Insert new transaction into GnuCash
                        const txGuid = randomUUID().replace(/-/g, '');
                        const postDate = `${tx.tx_date} 10:59:00`;

                        await client.query(
                            `INSERT INTO transactions (guid, currency_guid, num, post_date, enter_date, description)
               VALUES ($1, $2, '', $3, NOW() AT TIME ZONE 'UTC', $4)`,
                            [txGuid, usdGuid, postDate, tx.description]
                        );

                        await client.query(
                            `INSERT INTO splits (
                guid, tx_guid, account_guid, memo, action, reconcile_state, reconcile_date,
                value_num, value_denom, quantity_num, quantity_denom, lot_guid
              ) VALUES ($1, $2, $3, '', '', 'n', NULL, $4, 100, $4, 100, NULL)`,
                            [randomUUID().replace(/-/g, ''), txGuid, targetGuid, amountCents.toString()]
                        );

                        await client.query(
                            `INSERT INTO splits (
                guid, tx_guid, account_guid, memo, action, reconcile_state, reconcile_date,
                value_num, value_denom, quantity_num, quantity_denom, lot_guid
              ) VALUES ($1, $2, $3, '', '', 'n', NULL, $4, 100, $4, 100, NULL)`,
                            [randomUUID().replace(/-/g, ''), txGuid, offsetGuid, (-amountCents).toString()]
                        );

                        syncedEntries.push({ external_id: tx.external_id, tx_guid: txGuid });
                        totalInserted++;
                    }
                    await client.query('COMMIT');
                } catch (err) {
                    await client.query('ROLLBACK').catch(() => {});
                    throw err;
                }

                await queue.markSyncedWithGuids(syncedEntries);
                for (const extId of deletedExternalIds) {
                    await queue.deleteRow(extId);
                }
            } finally {
                client.release();
            }
        }

        return {
            inserted: totalInserted,
            updated: totalUpdated,
            removed: totalRemoved,
            queued: totalQueued,
            locked_dbs: lockedDbs,
        };
    }

    async getLockedDatabases(queue: TxQueue): Promise<string[]> {
        const knownDbs = await queue.getDistinctDatabases();
        const allDbs = new Set([...this.pools.keys(), ...knownDbs]);
        const lockedDbs: string[] = [];

        for (const dbName of allDbs) {
            const client = await this.getPool(dbName).connect();
            try {
                const lockRes = await client.query<{ count: string }>(
                    'SELECT COUNT(*)::text AS count FROM gnclock'
                );
                if (Number(lockRes.rows[0].count) > 0) {
                    lockedDbs.push(dbName);
                }
            } finally {
                client.release();
            }
        }

        return lockedDbs;
    }

    async validateDatabases(dbNames: string[]): Promise<string[]> {
        const unique = [...new Set(dbNames)];
        const invalid: string[] = [];

        for (const dbName of unique) {
            if (!/^[a-zA-Z0-9_-]+$/.test(dbName)) {
                invalid.push(dbName);
                continue;
            }

            const adminPool = new Pool({ ...this.baseConfig, database: 'postgres' });
            try {
                const { rows } = await adminPool.query(
                    'SELECT 1 FROM pg_database WHERE datname = $1 AND datistemplate = false',
                    [dbName]
                );
                if (rows.length === 0) {
                    invalid.push(dbName);
                }
            } finally {
                await adminPool.end();
            }
        }

        return invalid;
    }

    async close(): Promise<void> {
        await Promise.all(Array.from(this.pools.values()).map((p) => p.end()));
    }
}
