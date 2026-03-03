// src/graphql/schema.ts
import { makeExecutableSchema } from '@graphql-tools/schema';
import { DateTimeResolver, JSONResolver } from 'graphql-scalars';
import { typeDefs, resolvers } from './resolvers';

// Extend resolvers with scalars
const extendedResolvers = {
  ...resolvers,
  DateTime: DateTimeResolver,
  JSON: JSONResolver,
};

export const schema = makeExecutableSchema({
  typeDefs,
  resolvers: extendedResolvers,
});