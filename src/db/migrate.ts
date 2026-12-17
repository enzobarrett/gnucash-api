// src/db/migrate.ts
import path from 'path';
import { runner } from 'node-pg-migrate';

export async function runMigrations() {
    const databaseUrl = process.env.DATABASE_URL;
    if (!databaseUrl) {
        throw new Error('DATABASE_URL is not set');
    }

    // Resolves to <project-root>/migrations whether executed from src/db or dist/
    const migrationsDir = path.resolve(process.cwd(), 'migrations');

    await runner({
        databaseUrl,
        dir: migrationsDir,
        direction: 'up',
        migrationsTable: 'pgmigrations',
        checkOrder: true,
        log: (msg) => console.log(`[migrate] ${msg}`),
    });
}
