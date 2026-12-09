import assert from "node:assert/strict";
import { test } from "node:test";

import {
  BabelQueueError,
  EnvelopeCodec,
  hasLoneSurrogateEscape,
  SCHEMA_VERSION,
  SOURCE_LANG,
} from "../src/index.js";
import type { Meta } from "../src/index.js";

test("make produces the canonical shape", () => {
  const env = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 1042 });

  assert.equal(env.job, "urn:babel:orders:created");
  assert.equal(env.attempts, 0);
  assert.equal(env.meta.lang, SOURCE_LANG);
  assert.equal(env.meta.schema_version, SCHEMA_VERSION);
  assert.equal(env.meta.queue, "default");
  assert.ok(env.trace_id && env.meta.id, "trace_id and meta.id must be minted");
  assert.notEqual(env.trace_id, env.meta.id, "they must be distinct");
  assert.ok(env.meta.created_at > 0);
});

test("make rejects a blank URN", () => {
  assert.throws(() => EnvelopeCodec.make("   ", {}), BabelQueueError);
});

test("make honors queue and trace continuation", () => {
  const env = EnvelopeCodec.make(
    "urn:babel:orders:created",
    { order_id: 1 },
    { queue: "orders", traceId: "trace-123" },
  );

  assert.equal(env.meta.queue, "orders");
  assert.equal(env.trace_id, "trace-123");
});

test("encode/decode round-trips and validates", () => {
  const env = EnvelopeCodec.make(
    "urn:babel:orders:created",
    { order_id: 1042 },
    { queue: "orders" },
  );
  const body = EnvelopeCodec.encode(env);
  const got = EnvelopeCodec.decode(body);

  if (!EnvelopeCodec.accepts(got)) {
    assert.fail("round-tripped envelope must be accepted");
  }
  assert.equal(EnvelopeCodec.urn(got), env.job);
  assert.equal(got.trace_id, env.trace_id);
  assert.equal(got.meta.id, env.meta.id);
  assert.equal(got.data.order_id, 1042);
});

test("encode emits compact JSON, unescaped, with job first and no dead_letter", () => {
  const env = EnvelopeCodec.make(
    "urn:babel:catalog:item.indexed",
    { title: "Café — naïve ☕ A & B <x>/y" },
    { traceId: "t" },
  );
  const body = EnvelopeCodec.encode(env);

  assert.ok(body.startsWith('{"job":'), `job must be first: ${body}`);
  assert.ok(
    body.includes("Café — naïve ☕ A & B <x>/y"),
    `characters must be emitted literally (unescaped): ${body}`,
  );
  assert.ok(!body.includes("dead_letter"));
});

test("decode accepts the urn inbound alias", () => {
  const raw = JSON.stringify({
    urn: "urn:babel:orders:created",
    trace_id: "t",
    data: {},
    meta: {
      id: "i",
      queue: "q",
      lang: "node",
      schema_version: 1,
      created_at: 1,
    },
    attempts: 0,
  });
  const env = EnvelopeCodec.decode(raw);

  assert.equal(EnvelopeCodec.urn(env), "urn:babel:orders:created");
  assert.ok(EnvelopeCodec.accepts(env));
});

test("decode returns {} for malformed or non-object input", () => {
  assert.ok(!EnvelopeCodec.accepts(EnvelopeCodec.decode("not json")));
  assert.ok(!EnvelopeCodec.accepts(EnvelopeCodec.decode("[1,2,3]")));
  assert.ok(!EnvelopeCodec.accepts(EnvelopeCodec.decode("42")));
});

test("accepts rejects malformed envelopes", () => {
  const ok = EnvelopeCodec.decode(
    EnvelopeCodec.encode(
      EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }),
    ),
  );
  assert.ok(EnvelopeCodec.accepts(ok));

  assert.ok(!EnvelopeCodec.accepts({ ...ok, job: undefined, urn: undefined }));
  assert.ok(
    !EnvelopeCodec.accepts({
      ...ok,
      meta: { ...(ok.meta as Meta), schema_version: 2 },
    }),
  );
  assert.ok(!EnvelopeCodec.accepts({ ...ok, trace_id: "  " }));
  assert.ok(!EnvelopeCodec.accepts({ ...ok, data: undefined }));
  assert.ok(!EnvelopeCodec.accepts({ ...ok, attempts: 1.5 }));
});

test("fromMessage builds from a PolyglotMessage and continues the trace", () => {
  const message = {
    getBabelUrn: () => "urn:babel:orders:created",
    toPayload: () => ({ order_id: 7 }),
    getBabelTraceId: () => "carry-over",
  };
  const env = EnvelopeCodec.fromMessage(message, "orders");

  assert.equal(env.job, "urn:babel:orders:created");
  assert.equal(env.data.order_id, 7);
  assert.equal(env.trace_id, "carry-over");
  assert.equal(env.meta.queue, "orders");
});

// --- ADR-0045: a lone surrogate escape in any string is undecodable ------------------------------

const BS = String.fromCharCode(92);
const loneSurrogateBody = (inner: string): string =>
  `{"job":"urn:x","attempts":0,"trace_id":"t","meta":{"schema_version":1},"data":${inner}}`;

test("decode: a lone surrogate escape in a data value, a member name or a known member is undecodable", () => {
  const bodies = [
    loneSurrogateBody(`{"a":"${BS}ud800"}`),
    loneSurrogateBody(`{"a":"${BS}udc00"}`),
    loneSurrogateBody(`{"${BS}ud800":1}`),
    loneSurrogateBody(`{"a":"${BS}uD83D${BS}u0041"}`),
    loneSurrogateBody(`{"a":"${BS}ude00${BS}ud83d"}`),
    loneSurrogateBody(`{"a":"${BS}ud83d${BS}ud83d${BS}ude00"}`),
    `{"job":"urn:${BS}ud800","data":{}}`,
    `{"job":"urn:x","trace_id":"${BS}udfff","data":{}}`,
    `{"job":"urn:x","unknown":["${BS}ud800"],"data":{}}`,
  ];
  for (const body of bodies) {
    assert.deepEqual(EnvelopeCodec.decode(body), {}, body);
  }
});

test("decode: valid surrogate pairs, an escaped backslash and the boundary code units still decode", () => {
  const pair = EnvelopeCodec.decode(loneSurrogateBody(`{"a":"${BS}ud83d${BS}ude00","b":"${BS}uD83D${BS}uDE00"}`));
  assert.deepEqual(pair.data, { a: "\u{1F600}", b: "\u{1F600}" });
  const escaped = EnvelopeCodec.decode(loneSurrogateBody(`{"a":"${BS}${BS}ud800"}`));
  assert.deepEqual(escaped.data, { a: `${BS}ud800` });
  const boundary = EnvelopeCodec.decode(loneSurrogateBody(`{"a":"${BS}ud7ff${BS}ue000"}`));
  assert.deepEqual(boundary.data, { a: "퟿" });
  const raw = EnvelopeCodec.decode(loneSurrogateBody(`{"a":"\u{1F600}"}`));
  assert.deepEqual(raw.data, { a: "\u{1F600}" });
});

// --- ADR-0045 (encode side): an unpaired surrogate is refused -------------------------------------

test("encode: an unpaired surrogate in a value, a member name or a nested array throws", () => {
  const lone = ["\ud800", "\udc00", "a\ud83dz", "\ud83d"];
  for (const bad of lone) {
    const asValue = EnvelopeCodec.make("urn:babel:t", { k: bad });
    assert.throws(() => EnvelopeCodec.encode(asValue), BabelQueueError, `value ${JSON.stringify(bad)}`);

    const asKey = EnvelopeCodec.make("urn:babel:t", { [bad]: 1 });
    assert.throws(() => EnvelopeCodec.encode(asKey), BabelQueueError, `key ${JSON.stringify(bad)}`);

    const nested = EnvelopeCodec.make("urn:babel:t", { a: { b: [1, { c: bad }] } });
    assert.throws(() => EnvelopeCodec.encode(nested), BabelQueueError, `nested ${JSON.stringify(bad)}`);
  }
  const inTrace = EnvelopeCodec.make("urn:babel:t", {}, { traceId: "t\ud800" });
  assert.throws(() => EnvelopeCodec.encode(inTrace), BabelQueueError);
});

test("encode: valid pairs, boundary code units and a literal backslash-u text still encode", () => {
  const env = EnvelopeCodec.make("urn:babel:t", {
    emoji: "😀",
    pair: "\ud83d\ude00",
    low: "\ud7ff",
    high: "\ue000",
    text: "\\ud800",
    "😀": 1,
  });
  const raw = EnvelopeCodec.encode(env);
  assert.ok(raw.includes("😀"));
  const back = JSON.parse(raw) as { data: Record<string, unknown> };
  assert.equal(back.data.emoji, "😀");
  assert.equal(back.data.pair, "😀");
  assert.equal(back.data.low, "\ud7ff");
  assert.equal(back.data.high, "\ue000");
  assert.equal(back.data.text, "\\ud800");
  assert.equal(EnvelopeCodec.accepts(EnvelopeCodec.decode(raw)), true);
});

test("hasLoneSurrogateEscape is exported from the package root (ADR-0045)", () => {
  assert.equal(hasLoneSurrogateEscape('{"a":"\\ud800"}'), true);
  assert.equal(hasLoneSurrogateEscape('{"a":"\\udc00"}'), true);
  assert.equal(hasLoneSurrogateEscape('{"a":"\\ud83d\\ude00"}'), false);
  assert.equal(hasLoneSurrogateEscape('{"a":"\\\\ud800"}'), false);
  assert.equal(hasLoneSurrogateEscape('{"a":"plain"}'), false);
});
