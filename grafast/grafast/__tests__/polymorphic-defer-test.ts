import { expect } from "chai";
import { it } from "mocha";

import { constant, grafast, makeGrafastSchema } from "../dist/index.js";
import { resolveStreamDefer, streamToArray } from "./incrementalUtils.ts";

it("resolves the same abstract fields in sibling defers", async () => {
  const cat = { __typename: "Cat", id: "11" };
  const schema = makeGrafastSchema({
    typeDefs: /* GraphQL */ `
      type Query {
        pets: [Pet]
        pet: Pet
      }
      interface Pet {
        id: ID!
      }
      type Cat implements Pet {
        id: ID!
      }
    `,
    enableDeferStream: true,
    objects: {
      Query: {
        plans: {
          pets: () => constant([cat]),
          pet: () => constant(cat),
        },
      },
    },
  });
  const result = await grafast({
    schema,
    source: /* GraphQL */ `
      {
        ... @defer(label: "types") {
          pets {
            __typename
          }
          pet {
            __typename
          }
        }
        ... @defer(label: "ids") {
          pets {
            id
          }
          pet {
            id
          }
        }
      }
    `,
  });
  const payloads = await streamToArray(result);
  if (!Array.isArray(payloads)) {
    throw payloads.errors?.[0] ?? new Error("Expected deferred payloads");
  }
  expect(payloads[0]).to.deep.equal({
    data: {},
    pending: [
      { id: "0", label: "types", path: [] },
      { id: "1", label: "ids", path: [] },
    ],
    hasNext: true,
  });
  const { data, errors } = resolveStreamDefer(payloads);
  expect(errors).to.be.undefined;
  expect(data).to.deep.equal({ pets: [cat], pet: cat });
});
