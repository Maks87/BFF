// src/graphql/resolvers.ts
import { db } from '../db/connection';
import { businessEntity, outbox } from '../db/schema';
import { eq } from 'drizzle-orm';
import { sseManager } from '../services/sse-manager';
import { outboxProcessor } from '../services/outbox-processor';
import { v4 as uuidv4 } from 'uuid';
import { EventPayload } from '../types';

// Define GraphQL schema
export const typeDefs = `
  scalar JSON
  scalar DateTime

  type BusinessEntity {
    id: ID!
    status: String!
    data: JSON!
    updatedAt: DateTime!
  }

  input BusinessEntityInput {
    status: String!
    data: JSON!
  }

  type Query {
    getBusinessEntity(id: ID!): BusinessEntity
    getAllBusinessEntities: [BusinessEntity!]!
  }

  type Mutation {
    createBusinessEntity(input: BusinessEntityInput!): BusinessEntity!
    updateBusinessEntity(id: ID!, input: BusinessEntityInput!): BusinessEntity!
    deleteBusinessEntity(id: ID!): Boolean!
  }

  type Subscription {
    entityUpdated: BusinessEntity!
  }
`;

// Resolvers
export const resolvers = {
  Query: {
    getBusinessEntity: async (_: any, { id }: { id: string }) => {
      try {
        const entities = await db
          .select()
          .from(businessEntity)
          .where(eq(businessEntity.id, id));
        
        if (entities.length === 0) {
          throw new Error(`Business entity with id ${id} not found`);
        }
        
        return entities[0];
      } catch (error) {
        console.error('Error fetching business entity:', error);
        throw error;
      }
    },

    getAllBusinessEntities: async () => {
      try {
        return await db.select().from(businessEntity);
      } catch (error) {
        console.error('Error fetching all business entities:', error);
        throw error;
      }
    },
  },

  Mutation: {
    createBusinessEntity: async (_: any, { input }: { input: any }) => {
      try {
        // Begin transaction
        return await db.transaction(async (tx) => {
          // Create the business entity
          const [newEntity] = await tx
            .insert(businessEntity)
            .values({
              status: input.status,
              data: input.data,
            })
            .returning();

          // Add to outbox for event streaming
          await tx.insert(outbox).values({
            type: 'ENTITY_CREATED',
            payload: { entity: newEntity },
          });

          // Broadcast to SSE clients immediately
          const eventPayload: EventPayload = {
            type: 'ENTITY_CREATED',
            data: { entity: newEntity },
            timestamp: new Date(),
          };

          sseManager.sendToAll(eventPayload);

          return newEntity;
        });
      } catch (error) {
        console.error('Error creating business entity:', error);
        throw error;
      }
    },

    updateBusinessEntity: async (_: any, { id, input }: { id: string, input: any }) => {
      try {
        // Begin transaction
        return await db.transaction(async (tx) => {
          // Update the business entity
          const [updatedEntity] = await tx
            .update(businessEntity)
            .set({
              status: input.status,
              data: input.data,
              updatedAt: new Date(),
            })
            .where(eq(businessEntity.id, id))
            .returning();

          if (!updatedEntity) {
            throw new Error(`Business entity with id ${id} not found`);
          }

          // Add to outbox for event streaming
          await tx.insert(outbox).values({
            type: 'ENTITY_UPDATED',
            payload: { entity: updatedEntity },
          });

          // Broadcast to SSE clients immediately
          const eventPayload: EventPayload = {
            type: 'ENTITY_UPDATED',
            data: { entity: updatedEntity },
            timestamp: new Date(),
          };

          sseManager.sendToAll(eventPayload);

          return updatedEntity;
        });
      } catch (error) {
        console.error('Error updating business entity:', error);
        throw error;
      }
    },

    deleteBusinessEntity: async (_: any, { id }: { id: string }) => {
      try {
        // Begin transaction
        return await db.transaction(async (tx) => {
          // Get the entity before deletion to include in the event
          const entities = await tx
            .select()
            .from(businessEntity)
            .where(eq(businessEntity.id, id));

          if (entities.length === 0) {
            throw new Error(`Business entity with id ${id} not found`);
          }

          const deletedEntity = entities[0];

          // Delete the business entity
          const result = await tx
            .delete(businessEntity)
            .where(eq(businessEntity.id, id));

          if (result.rowCount === 0) {
            return false;
          }

          // Add to outbox for event streaming
          await tx.insert(outbox).values({
            type: 'ENTITY_DELETED',
            payload: { entityId: id },
          });

          // Broadcast to SSE clients immediately
          const eventPayload: EventPayload = {
            type: 'ENTITY_DELETED',
            data: { entityId: id },
            timestamp: new Date(),
          };

          sseManager.sendToAll(eventPayload);

          return true;
        });
      } catch (error) {
        console.error('Error deleting business entity:', error);
        throw error;
      }
    },
  },
};