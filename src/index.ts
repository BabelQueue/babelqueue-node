/**
 * BabelQueue — Polyglot Queues, Simplified.
 *
 * The framework-agnostic Node/TypeScript core: the canonical wire-envelope codec,
 * contracts and dead-letter helpers. Zero runtime dependencies.
 *
 * ```ts
 * import { EnvelopeCodec } from "@babelqueue/core";
 *
 * const env = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 1042 });
 * const body = EnvelopeCodec.encode(env); // publish body to Redis / RabbitMQ / ...
 * ```
 *
 * Full spec: https://babelqueue.com
 */

export {
  EnvelopeCodec,
  FORBIDDEN_KEY_WARNING_CODE,
  hasLoneSurrogateEscape,
  NON_STRING_JOB_WARNING_CODE,
  SCHEMA_VERSION,
  SOURCE_LANG,
} from "./codec.js";
export type {
  DeadLetter,
  DecodeOptions,
  EncodeOptions,
  Envelope,
  IncomingEnvelope,
  MakeOptions,
  Meta,
} from "./codec.js";

export type { HasTraceId, HeaderCarrier, PolyglotMessage } from "./contracts.js";

export { retryBackoffBound, retryBackoffDelay } from "./backoff.js";
export type { RetryBackoffOptions, RetryJitter } from "./backoff.js";

export { buildPoisonRecord } from "./poisonRecord.js";

export { classifyBody } from "./bodyVerdict.js";
export type { BodyVerdict } from "./bodyVerdict.js";

export type { DeadLetterEvent, DeadLetterObserver } from "./deadLetterObserver.js";

export { annotate } from "./deadLetter.js";
export type { AnnotateOptions } from "./deadLetter.js";
export * as deadLetter from "./deadLetter.js";

export { UnknownUrnStrategy } from "./routing.js";

export {
  BabelQueueError,
  UnknownUrnError,
  InvalidPayloadError,
  InvalidEnvelopeKeyError,
} from "./errors.js";

export { Wrap, InMemoryStore } from "./idempotency.js";
export type { Handler, Store } from "./idempotency.js";

export * as schema from "./schema.js";
export { sensitivePaths } from "./schema.js";
export type {
  MapProviderOptions,
  RegisteredSchemaWarning,
  SchemaNode,
  SchemaProvider,
  SchemaWarning,
  SensitivePath,
} from "./schema.js";

export * as gdpr from "./gdpr.js";
export {
  AesGcmCipher,
  protect,
  unprotect,
  DecryptError,
  InvalidKeySizeError,
  MalformedCiphertextError,
} from "./gdpr.js";
export type { Cipher } from "./gdpr.js";

export { redrive, resetForRedrive } from "./redrive.js";
export type {
  RedriveIO,
  RedriveItem,
  RedriveMessage,
  RedriveOptions,
  RedriveResult,
} from "./redrive.js";

export { HEADER_REPLAY_BYPASS, isReplay, bypassExternalEffects } from "./replay.js";

export { Outbox, OutboxRelay, InMemoryOutboxStore } from "./outbox.js";
export type {
  OutboxStore,
  OutboxTransport,
  OutboxRecord,
  OutboxRelayResult,
  OutboxRelayOptions,
  Sleeper,
} from "./outbox.js";
