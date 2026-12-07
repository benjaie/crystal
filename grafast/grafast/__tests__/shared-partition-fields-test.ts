/* eslint-disable graphile-export/exhaustive-deps, graphile-export/export-methods, graphile-export/export-plans, graphile-export/export-instances, graphile-export/no-nested */
import { expect } from "chai";
import { parse } from "graphql";
import { it } from "mocha";

import {
  constant,
  execute,
  get,
  makeGrafastSchema,
  object,
  type ObjectStep,
  prepare,
  sideEffect,
  type Step,
} from "../dist/index.js";
import type { GrafastPlanJSONv1 } from "../dist/planJSONInterfaces.js";

const rows = [
  { kind: "Blue", values: [1, 2], detail: { value: 10 } },
  { kind: "Red", values: [], detail: null },
  { kind: "Blue", values: null, detail: { value: 30 } },
  { kind: "Red", values: [4], detail: { value: 40 } },
  { kind: "Green", values: [5], detail: { value: 50 } },
];
type Row = (typeof rows)[number];
type RowStep = ObjectStep<{ source: Step<Row> }>;

const fields = {
  related($row: RowStep) {
    return $row.getStepForKey("source");
  },
  values($row: RowStep) {
    return get($row.getStepForKey("source"), "values");
  },
  detail($row: RowStep) {
    return get($row.getStepForKey("source"), "detail");
  },
};
const schema = makeGrafastSchema({
  typeDefs: `
    type Query { rows: [Row!]! }
    interface Row { values: [Int!], detail: Detail, related: Row, checkedDetail: Detail }
    type Blue implements Row { values: [Int!], detail: Detail, related: Row, checkedDetail: Detail }
    type Red implements Row { values: [Int!], detail: Detail, related: Row, checkedDetail: Detail }
    type Green implements Row { values: [Int!], detail: Detail, related: Row, checkedDetail: Detail }
    type Detail { value: Int! }
  `,
  objects: {
    Query: { plans: { rows: () => constant(rows) } },
    Blue: { plans: { ...fields, checkedDetail: fields.detail } },
    Green: { plans: { ...fields, checkedDetail: fields.detail } },
    Red: {
      plans: {
        ...fields,
        checkedDetail($row: RowStep) {
          sideEffect($row, ({ source }) => {
            if (source.detail?.value === 40) throw new Error("blocked");
          });
          return fields.detail($row);
        },
      },
    },
  },
  interfaces: {
    Row: {
      planType($source) {
        return {
          $__typename: get($source, "kind"),
          planForType(type) {
            return object({ source: $source, name: constant(type.name) });
          },
        };
      },
    },
  },
  enableDeferStream: false,
});

function plan(source: string) {
  const args = { schema, document: parse(source) };
  const prepared = prepare(args);
  if (prepared.errors) throw prepared.errors[0];
  const { buckets } =
    prepared.operationPlan.generatePlanJSON() as GrafastPlanJSONv1;
  const poly = buckets.find((b) => b.reason.type === "polymorphic")!;
  const children = buckets.filter((b) => poly.childIds.includes(b.id));
  return { args, children };
}

it("shares list items and nullable objects across interleaved partition rows", async () => {
  const { args, children } = plan(`{
    rows {
      values
      ... on Blue { detail { blue: value } }
      ... on Red { detail { red: value } }
      ... on Green { detail { green: value } }
    }
  }`);
  expect(children.map((b) => b.reason.type)).to.have.members([
    "polymorphicPartition",
    "polymorphicPartition",
    "polymorphicPartition",
    "listItem",
    "nullableBoundary",
  ]);
  expect(await execute(args)).to.deep.equal({
    data: {
      rows: [
        { values: [1, 2], detail: { blue: 10 } },
        { values: [], detail: null },
        { values: null, detail: { blue: 30 } },
        { values: [4], detail: { red: 40 } },
        { values: [5], detail: { green: 50 } },
      ],
    },
  });
});

it("keeps boundaries in their partitions when only some types select a field", async () => {
  const { args, children } = plan(`{
    rows { __typename ... on Red { values detail { value } } ... on Green { values detail { value } } }
  }`);
  expect(children.map((b) => b.reason.type)).to.have.members([
    "polymorphicPartition",
    "polymorphicPartition",
    "polymorphicPartition",
  ]);
  expect(await execute(args)).to.deep.equal({
    data: {
      rows: [
        { __typename: "Blue" },
        { __typename: "Red", values: [], detail: null },
        { __typename: "Blue" },
        { __typename: "Red", values: [4], detail: { value: 40 } },
        { __typename: "Green", values: [5], detail: { value: 50 } },
      ],
    },
  });
});

it("plans a shared abstract field directly under the polymorphic layer", async () => {
  const { args, children } = plan(`{
    rows { related { __typename ... on Red { values } } }
  }`);
  expect(children.map((b) => b.reason.type)).to.have.members([
    "polymorphicPartition",
    "polymorphicPartition",
    "polymorphicPartition",
    "polymorphic",
  ]);
  expect(await execute(args)).to.deep.equal({
    data: {
      rows: [
        { related: { __typename: "Blue" } },
        { related: { __typename: "Red", values: [] } },
        { related: { __typename: "Blue" } },
        { related: { __typename: "Red", values: [4] } },
        { related: { __typename: "Green" } },
      ],
    },
  });
});

it("keeps the boundary after a partition-local side effect", async () => {
  const { args, children } = plan(`{
    rows { detail: checkedDetail { value } }
  }`);
  expect(children.map((b) => b.reason.type)).to.have.members([
    "polymorphicPartition",
    "polymorphicPartition",
    "polymorphicPartition",
  ]);
  const result = await execute(args);
  if (!("data" in result)) throw new Error("Expected a single payload");
  expect(result.data).to.deep.equal({
    rows: [
      { detail: { value: 10 } },
      { detail: null },
      { detail: { value: 30 } },
      { detail: null },
      { detail: { value: 50 } },
    ],
  });
  expect(
    result.errors?.map((error) => [error.message, error.path]),
  ).to.deep.equal([["blocked", ["rows", 3, "detail"]]]);
});
