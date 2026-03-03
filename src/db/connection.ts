// src/db/connection.ts
import { Pool } from 'pg';
import { drizzle } from 'drizzle-orm/node-postgres';
import { config } from '../config';

// Create a PostgreSQL connection pool
export const pool = new Pool({
  host: config.db.host,
  port: config.db.port,
  user: config.db.user,
  password: config.db.password,
  database: config.db.database,
});

// Create Drizzle ORM instance
export const db = drizzle(pool);

// Export the pool for direct use when needed
export { pool };