// src/db/schema.ts
import { pgTable, uuid, text, jsonb, boolean, timestamp } from 'drizzle-orm/pg-core';
import { InferSelectModel } from 'drizzle-orm';

export const businessEntity = pgTable('business_entity', {
  id: uuid('id').primaryKey().defaultRandom(),
  status: text('status').notNull(),
  data: jsonb('data').notNull(),
  updatedAt: timestamp('updated_at').defaultNow(),
});

export const outbox = pgTable('outbox', {
  id: uuid('id').primaryKey().defaultRandom(),
  type: text('type').notNull(),
  payload: jsonb('payload').notNull(),
  processed: boolean('processed').default(false),
  createdAt: timestamp('created_at').defaultNow(),
  processedAt: timestamp('processed_at'),
});

// Type inference
export type BusinessEntity = InferSelectModel<typeof businessEntity>;
export type OutboxEvent = InferSelectModel<typeof outbox>;