import { isSafeKey } from "../internal/http";
import { UTF8_ENCODER } from "../internal/text";
import type { WebSocketBinaryFrame } from "../websocket";
import type { LiveStateTransportCodec, StateDeltaMessage, StateOpcodeValue } from "./index";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
const MAX_DEPTH = 64;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_UINT64 = 0xffffffffffffffffn;
const MIN_INT64 = -0x8000000000000000n;

class ByteWriter {
  private buf = new Uint8Array(64);
  private view = new DataView(this.buf.buffer);
  private offset = 0;

  private ensure(extra: number): void {
    const needed = this.offset + extra;
    if (needed <= this.buf.length) return;
    let nextLen = this.buf.length * 2;
    while (nextLen < needed) nextLen *= 2;
    const grown = new Uint8Array(nextLen);
    grown.set(this.buf.subarray(0, this.offset));
    this.buf = grown;
    this.view = new DataView(this.buf.buffer);
  }

  writeU8(v: number): void {
    this.ensure(1);
    this.buf[this.offset++] = v & 0xff;
  }

  writeU16(v: number): void {
    this.ensure(2);
    this.view.setUint16(this.offset, v, false);
    this.offset += 2;
  }

  writeU32(v: number): void {
    this.ensure(4);
    this.view.setUint32(this.offset, v, false);
    this.offset += 4;
  }

  writeI8(v: number): void {
    this.ensure(1);
    this.view.setInt8(this.offset, v);
    this.offset += 1;
  }

  writeI16(v: number): void {
    this.ensure(2);
    this.view.setInt16(this.offset, v, false);
    this.offset += 2;
  }

  writeI32(v: number): void {
    this.ensure(4);
    this.view.setInt32(this.offset, v, false);
    this.offset += 4;
  }

  writeBigU64(v: bigint): void {
    this.ensure(8);
    this.view.setBigUint64(this.offset, v, false);
    this.offset += 8;
  }

  writeBigI64(v: bigint): void {
    this.ensure(8);
    this.view.setBigInt64(this.offset, v, false);
    this.offset += 8;
  }

  writeF64(v: number): void {
    this.ensure(8);
    this.view.setFloat64(this.offset, v, false);
    this.offset += 8;
  }

  writeBytes(bytes: Uint8Array): void {
    this.ensure(bytes.byteLength);
    this.buf.set(bytes, this.offset);
    this.offset += bytes.byteLength;
  }

  finish(): Uint8Array<ArrayBuffer> {
    return this.buf.slice(0, this.offset);
  }
}

function writeInt64(writer: ByteWriter, value: bigint): void {
  if (value >= 0n) {
    if (value <= 0x7fn) {
      writer.writeU8(Number(value));
    } else if (value <= 0xffn) {
      writer.writeU8(0xcc);
      writer.writeU8(Number(value));
    } else if (value <= 0xffffn) {
      writer.writeU8(0xcd);
      writer.writeU16(Number(value));
    } else if (value <= 0xffffffffn) {
      writer.writeU8(0xce);
      writer.writeU32(Number(value));
    } else if (value <= MAX_UINT64) {
      writer.writeU8(0xcf);
      writer.writeBigU64(value);
    } else {
      throw new RangeError("MessagePack unsigned integer exceeds 64 bits");
    }
    return;
  }
  if (value >= -32n) {
    writer.writeU8(Number(value) & 0xff);
  } else if (value >= -128n) {
    writer.writeU8(0xd0);
    writer.writeI8(Number(value));
  } else if (value >= -32768n) {
    writer.writeU8(0xd1);
    writer.writeI16(Number(value));
  } else if (value >= -2147483648n) {
    writer.writeU8(0xd2);
    writer.writeI32(Number(value));
  } else if (value >= MIN_INT64) {
    writer.writeU8(0xd3);
    writer.writeBigI64(value);
  } else {
    throw new RangeError("MessagePack signed integer exceeds 64 bits");
  }
}

function writeString(writer: ByteWriter, value: string): void {
  const bytes = UTF8_ENCODER.encode(value);
  const len = bytes.byteLength;
  if (len <= 31) {
    writer.writeU8(0xa0 | len);
  } else if (len <= 0xff) {
    writer.writeU8(0xd9);
    writer.writeU8(len);
  } else if (len <= 0xffff) {
    writer.writeU8(0xda);
    writer.writeU16(len);
  } else if (len <= 0xffffffff) {
    writer.writeU8(0xdb);
    writer.writeU32(len);
  } else {
    throw new RangeError("MessagePack string exceeds 32-bit length");
  }
  writer.writeBytes(bytes);
}

function writeBinary(writer: ByteWriter, bytes: Uint8Array): void {
  const len = bytes.byteLength;
  if (len <= 0xff) {
    writer.writeU8(0xc4);
    writer.writeU8(len);
  } else if (len <= 0xffff) {
    writer.writeU8(0xc5);
    writer.writeU16(len);
  } else if (len <= 0xffffffff) {
    writer.writeU8(0xc6);
    writer.writeU32(len);
  } else {
    throw new RangeError("MessagePack binary payload exceeds 32-bit length");
  }
  writer.writeBytes(bytes);
}

function writeArrayHeader(writer: ByteWriter, len: number): void {
  if (len <= 15) {
    writer.writeU8(0x90 | len);
  } else if (len <= 0xffff) {
    writer.writeU8(0xdc);
    writer.writeU16(len);
  } else if (len <= 0xffffffff) {
    writer.writeU8(0xdd);
    writer.writeU32(len);
  } else {
    throw new RangeError("MessagePack array exceeds 32-bit length");
  }
}

function encodeObjectValue(writer: ByteWriter, value: object, depth: number): void {
  if (value instanceof Uint8Array) {
    writeBinary(writer, value);
    return;
  }
  if (ArrayBuffer.isView(value)) {
    writeBinary(writer, new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
    return;
  }
  if (value instanceof ArrayBuffer) {
    writeBinary(writer, new Uint8Array(value));
    return;
  }
  if (Array.isArray(value)) {
    writeArrayHeader(writer, value.length);
    for (let i = 0; i < value.length; i += 1) {
      encodeValue(writer, value[i], depth + 1);
    }
    return;
  }
  if (value instanceof Map) {
    writeMapHeader(writer, value.size);
    for (const [k, v] of value.entries()) {
      encodeValue(writer, k, depth + 1);
      encodeValue(writer, v, depth + 1);
    }
    return;
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).filter((key) => record[key] !== undefined);
  writeMapHeader(writer, keys.length);
  for (const key of keys) {
    writeString(writer, key);
    encodeValue(writer, record[key], depth + 1);
  }
}

function encodeValue(writer: ByteWriter, value: unknown, depth: number): void {
  if (depth > MAX_DEPTH) {
    throw new RangeError("MessagePack nesting depth exceeded");
  }
  if (value === null || value === undefined) {
    writer.writeU8(0xc0);
    return;
  }
  switch (typeof value) {
    case "boolean":
      writer.writeU8(value ? 0xc3 : 0xc2);
      return;
    case "bigint":
      writeInt64(writer, value);
      return;
    case "number":
      if (Number.isInteger(value) && !Object.is(value, -0) && Number.isSafeInteger(value)) {
        writeInt64(writer, BigInt(value));
      } else {
        writer.writeU8(0xcb);
        writer.writeF64(value);
      }
      return;
    case "string":
      writeString(writer, value);
      return;
    case "object":
      encodeObjectValue(writer, value, depth);
      return;
    default:
      throw new TypeError(`Unsupported MessagePack value type: ${typeof value}`);
  }
}

function writeMapHeader(writer: ByteWriter, len: number): void {
  if (len <= 15) {
    writer.writeU8(0x80 | len);
  } else if (len <= 0xffff) {
    writer.writeU8(0xde);
    writer.writeU16(len);
  } else if (len <= 0xffffffff) {
    writer.writeU8(0xdf);
    writer.writeU32(len);
  } else {
    throw new RangeError("MessagePack map exceeds 32-bit length");
  }
}

class ByteReader {
  private readonly bytes: Uint8Array;
  private readonly view: DataView;
  offset = 0;

  constructor(frame: WebSocketBinaryFrame) {
    if (frame instanceof ArrayBuffer) {
      this.bytes = new Uint8Array(frame);
    } else {
      this.bytes = new Uint8Array(frame.buffer, frame.byteOffset, frame.byteLength);
    }
    this.view = new DataView(this.bytes.buffer, this.bytes.byteOffset, this.bytes.byteLength);
  }

  get remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  private need(count: number): void {
    if (count < 0 || this.offset + count > this.bytes.byteLength) {
      throw new RangeError("Unexpected end of MessagePack buffer");
    }
  }

  readU8(): number {
    this.need(1);
    const val = this.bytes[this.offset] ?? 0;
    this.offset += 1;
    return val;
  }

  readU16(): number {
    this.need(2);
    const val = this.view.getUint16(this.offset, false);
    this.offset += 2;
    return val;
  }

  readU32(): number {
    this.need(4);
    const val = this.view.getUint32(this.offset, false);
    this.offset += 4;
    return val;
  }

  readI8(): number {
    this.need(1);
    const val = this.view.getInt8(this.offset);
    this.offset += 1;
    return val;
  }

  readI16(): number {
    this.need(2);
    const val = this.view.getInt16(this.offset, false);
    this.offset += 2;
    return val;
  }

  readI32(): number {
    this.need(4);
    const val = this.view.getInt32(this.offset, false);
    this.offset += 4;
    return val;
  }

  readBigU64(): bigint {
    this.need(8);
    const val = this.view.getBigUint64(this.offset, false);
    this.offset += 8;
    return val;
  }

  readBigI64(): bigint {
    this.need(8);
    const val = this.view.getBigInt64(this.offset, false);
    this.offset += 8;
    return val;
  }

  readF32(): number {
    this.need(4);
    const val = this.view.getFloat32(this.offset, false);
    this.offset += 4;
    return val;
  }

  readF64(): number {
    this.need(8);
    const val = this.view.getFloat64(this.offset, false);
    this.offset += 8;
    return val;
  }

  readSlice(length: number): Uint8Array<ArrayBuffer> {
    this.need(length);
    const slice = this.bytes.slice(this.offset, this.offset + length);
    this.offset += length;
    return slice;
  }

  readString(length: number): string {
    this.need(length);
    const sub = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return UTF8_DECODER.decode(sub);
  }
}

function decodeValue(reader: ByteReader, depth: number): unknown {
  if (depth > MAX_DEPTH) {
    throw new RangeError("MessagePack nesting depth exceeded");
  }
  const tag = reader.readU8();
  if (tag <= 0x7f) return tag;
  if (tag >= 0xe0) return tag - 256;
  if ((tag & 0xe0) === 0xa0) return reader.readString(tag & 0x1f);
  if ((tag & 0xf0) === 0x90) return decodeArray(reader, tag & 0x0f, depth + 1);
  if ((tag & 0xf0) === 0x80) return decodeMap(reader, tag & 0x0f, depth + 1);

  switch (tag) {
    case 0xc0:
      return null;
    case 0xc2:
      return false;
    case 0xc3:
      return true;
    case 0xc4:
      return reader.readSlice(reader.readU8());
    case 0xc5:
      return reader.readSlice(reader.readU16());
    case 0xc6:
      return reader.readSlice(reader.readU32());
    case 0xca:
      return reader.readF32();
    case 0xcb:
      return reader.readF64();
    case 0xcc:
      return reader.readU8();
    case 0xcd:
      return reader.readU16();
    case 0xce:
      return reader.readU32();
    case 0xcf: {
      const val = reader.readBigU64();
      return val <= MAX_SAFE_BIGINT ? Number(val) : val;
    }
    case 0xd0:
      return reader.readI8();
    case 0xd1:
      return reader.readI16();
    case 0xd2:
      return reader.readI32();
    case 0xd3: {
      const val = reader.readBigI64();
      return val >= MIN_SAFE_BIGINT && val <= MAX_SAFE_BIGINT ? Number(val) : val;
    }
    case 0xd9:
      return reader.readString(reader.readU8());
    case 0xda:
      return reader.readString(reader.readU16());
    case 0xdb:
      return reader.readString(reader.readU32());
    case 0xdc:
      return decodeArray(reader, reader.readU16(), depth + 1);
    case 0xdd:
      return decodeArray(reader, reader.readU32(), depth + 1);
    case 0xde:
      return decodeMap(reader, reader.readU16(), depth + 1);
    case 0xdf:
      return decodeMap(reader, reader.readU32(), depth + 1);
    default:
      throw new RangeError(`Unsupported MessagePack tag: 0x${tag.toString(16)}`);
  }
}

function decodeArray(reader: ByteReader, length: number, depth: number): unknown[] {
  if (length > reader.remaining) {
    throw new RangeError("Unexpected end of MessagePack buffer");
  }
  if (length > 0 && depth > MAX_DEPTH) {
    throw new RangeError("MessagePack nesting depth exceeded");
  }
  const out = new Array<unknown>(length);
  for (let i = 0; i < length; i += 1) {
    out[i] = decodeValue(reader, depth);
  }
  return out;
}

function decodeMap(reader: ByteReader, length: number, depth: number): Record<string, unknown> {
  if (length > Math.floor(reader.remaining / 2)) {
    throw new RangeError("Unexpected end of MessagePack buffer");
  }
  if (length > 0 && depth > MAX_DEPTH) {
    throw new RangeError("MessagePack nesting depth exceeded");
  }
  const out: Record<string, unknown> = {};
  for (let i = 0; i < length; i += 1) {
    const rawKey = decodeValue(reader, depth);
    const val = decodeValue(reader, depth);
    const key = typeof rawKey === "string" ? rawKey : String(rawKey);
    if (isSafeKey(key)) {
      out[key] = val;
    }
  }
  return out;
}

/** Encode a JavaScript value into canonical MessagePack bytes matching `msgspec.msgpack`. */
export function encodeMsgpack(value: unknown): Uint8Array<ArrayBuffer> {
  const writer = new ByteWriter();
  encodeValue(writer, value, 0);
  return writer.finish();
}

/** Decode canonical MessagePack bytes into a JavaScript value, preserving 64-bit integers as `bigint` when needed. */
export function decodeMsgpack(frame: WebSocketBinaryFrame): unknown {
  const reader = new ByteReader(frame);
  const value = decodeValue(reader, 0);
  if (reader.remaining !== 0) {
    throw new RangeError("Trailing bytes after MessagePack value");
  }
  return value;
}

function toBigInt(value: unknown): bigint | null {
  if (typeof value === "bigint") {
    return value >= MIN_INT64 && value <= MAX_UINT64 ? value : null;
  }
  if (typeof value === "number" && Number.isInteger(value) && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  return null;
}

function toNonNegativeInt(value: unknown): number | null {
  if (typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 0xffffffff) {
    return value;
  }
  if (typeof value === "bigint" && value >= 0n && value <= 0xffffffffn) {
    return Number(value);
  }
  return null;
}

function toSafeSequence(value: unknown): number | null {
  if (typeof value === "number" && Number.isInteger(value) && value >= 0 && Number.isSafeInteger(value)) {
    return value;
  }
  if (typeof value === "bigint" && value >= 0n && value <= MAX_SAFE_BIGINT) {
    return Number(value);
  }
  return null;
}

const OP_FIELD_SET = 0x01;
const OP_FIELD_DELETE = 0x02;
const OP_OBJECT_REPLACE = 0x03;
const OP_SYNC_REQUEST = 0x04;
const OP_SYNC_RESPONSE = 0x05;
const OP_ACTION_CALL = 0x06;
const OP_ACTION_RESULT = 0x07;
const OP_BATCH_PATCH = 0x08;
const OP_PING = 0x09;
const OP_PONG = 0x0a;

function appendPositiveSeq(payload: unknown[], sequence: number | undefined): unknown[] {
  if (sequence !== undefined && sequence > 0) {
    payload.push(sequence);
  }
  return payload;
}

function buildHeartbeatPayload(op: number, delta: StateDeltaMessage): unknown[] {
  const payload: unknown[] = [op, delta.stateId];
  const ts = delta.timestampNs ?? 0n;
  const seq = delta.sequence ?? 0;
  if (op === OP_PONG && seq > 0) {
    payload.push(ts, seq);
  } else if (ts !== 0n) {
    payload.push(ts);
  }
  return payload;
}

/** Encode a `StateDeltaMessage` into the compact positional MessagePack array used by `LiveState`. */
function encodeLiveStateDelta(delta: StateDeltaMessage): Uint8Array<ArrayBuffer> {
  const op = delta.opcode;
  let payload: unknown[];
  switch (op) {
    case OP_FIELD_SET:
    case OP_OBJECT_REPLACE:
      payload = appendPositiveSeq(
        [op, delta.stateId, delta.fieldId ?? 0, delta.timestampNs ?? 0n, delta.value ?? null],
        delta.sequence,
      );
      break;
    case OP_FIELD_DELETE:
      payload = appendPositiveSeq([op, delta.stateId, delta.fieldId ?? 0, delta.timestampNs ?? 0n], delta.sequence);
      break;
    case OP_SYNC_REQUEST:
      payload = appendPositiveSeq([op, delta.stateId], delta.lastSequence);
      break;
    case OP_SYNC_RESPONSE:
      payload = appendPositiveSeq([op, delta.stateId, delta.value ?? {}], delta.sequence);
      break;
    case OP_ACTION_CALL:
      payload = [op, delta.stateId, delta.fieldId ?? 0, delta.callId ?? 0n, delta.value ?? null];
      break;
    case OP_ACTION_RESULT:
      payload = [op, delta.stateId, delta.callId ?? 0n, delta.value ?? null];
      break;
    case OP_BATCH_PATCH:
      payload = appendPositiveSeq([op, delta.stateId, delta.timestampNs ?? 0n, delta.value ?? {}], delta.sequence);
      break;
    case OP_PING:
    case OP_PONG:
      payload = buildHeartbeatPayload(op, delta);
      break;
    default:
      throw new TypeError(`Unsupported LiveState opcode: ${String(op)}`);
  }
  return encodeMsgpack(payload);
}

function withOptionalSeq(msg: StateDeltaMessage, seq: number): StateDeltaMessage {
  if (seq > 0) msg.sequence = seq;
  return msg;
}

function decodeFieldDelta(opcode: StateOpcodeValue, stateId: bigint, raw: unknown[]): StateDeltaMessage | null {
  const hasValue = opcode !== OP_FIELD_DELETE;
  const baseLen = hasValue ? 5 : 4;
  if (raw.length !== baseLen && raw.length !== baseLen + 1) return null;
  const fieldId = toNonNegativeInt(raw[2]);
  const timestampNs = toBigInt(raw[3]);
  const sequence = raw.length === baseLen + 1 ? toSafeSequence(raw[baseLen]) : 0;
  if (fieldId === null || timestampNs === null || sequence === null) return null;
  const msg: StateDeltaMessage = { opcode, stateId, fieldId, timestampNs };
  if (hasValue) msg.value = raw[4];
  return withOptionalSeq(msg, sequence);
}

function decodeSyncDelta(opcode: StateOpcodeValue, stateId: bigint, raw: unknown[]): StateDeltaMessage | null {
  if (opcode === OP_SYNC_REQUEST) {
    if (raw.length !== 2 && raw.length !== 3) return null;
    const lastSequence = raw.length === 3 ? toSafeSequence(raw[2]) : 0;
    if (lastSequence === null) return null;
    return lastSequence > 0 ? { opcode, stateId, lastSequence } : { opcode, stateId };
  }
  if (raw.length !== 3 && raw.length !== 4) return null;
  const sequence = raw.length === 4 ? toSafeSequence(raw[3]) : 0;
  if (sequence === null) return null;
  return withOptionalSeq({ opcode, stateId, value: raw[2] }, sequence);
}

function decodeActionDelta(opcode: StateOpcodeValue, stateId: bigint, raw: unknown[]): StateDeltaMessage | null {
  if (opcode === OP_ACTION_CALL) {
    if (raw.length !== 5) return null;
    const fieldId = toNonNegativeInt(raw[2]);
    const callId = toBigInt(raw[3]);
    if (fieldId === null || callId === null) return null;
    return { opcode, stateId, fieldId, callId, value: raw[4] };
  }
  if (raw.length !== 4) return null;
  const callId = toBigInt(raw[2]);
  if (callId === null) return null;
  return { opcode, stateId, callId, value: raw[3] };
}

function decodeBatchOrHeartbeat(opcode: StateOpcodeValue, stateId: bigint, raw: unknown[]): StateDeltaMessage | null {
  if (opcode === OP_BATCH_PATCH) {
    if (raw.length !== 4 && raw.length !== 5) return null;
    const timestampNs = toBigInt(raw[2]);
    const sequence = raw.length === 5 ? toSafeSequence(raw[4]) : 0;
    if (timestampNs === null || sequence === null) return null;
    return withOptionalSeq({ opcode, stateId, timestampNs, value: raw[3] }, sequence);
  }
  const maxLen = opcode === OP_PONG ? 4 : 3;
  if (raw.length < 2 || raw.length > maxLen) return null;
  const timestampNs = raw.length >= 3 ? toBigInt(raw[2]) : 0n;
  const sequence = raw.length === 4 ? toSafeSequence(raw[3]) : 0;
  if (timestampNs === null || sequence === null) return null;
  const msg: StateDeltaMessage = { opcode, stateId };
  if (timestampNs !== 0n) msg.timestampNs = timestampNs;
  return withOptionalSeq(msg, sequence);
}

/** Decode a compact positional MessagePack array into a `StateDeltaMessage`, or `null` when malformed. */
function decodeLiveStateDelta(frame: WebSocketBinaryFrame): StateDeltaMessage | null {
  let raw: unknown;
  try {
    raw = decodeMsgpack(frame);
  } catch {
    return null;
  }
  if (!Array.isArray(raw) || raw.length < 2) return null;
  const op = toNonNegativeInt(raw[0]);
  const stateId = toBigInt(raw[1]);
  if (op === null || stateId === null || op < OP_FIELD_SET || op > OP_PONG) return null;
  const opcode = op as StateOpcodeValue;
  switch (opcode) {
    case OP_FIELD_SET:
    case OP_FIELD_DELETE:
    case OP_OBJECT_REPLACE:
      return decodeFieldDelta(opcode, stateId, raw);
    case OP_SYNC_REQUEST:
    case OP_SYNC_RESPONSE:
      return decodeSyncDelta(opcode, stateId, raw);
    case OP_ACTION_CALL:
    case OP_ACTION_RESULT:
      return decodeActionDelta(opcode, stateId, raw);
    case OP_BATCH_PATCH:
    case OP_PING:
    case OP_PONG:
      return decodeBatchOrHeartbeat(opcode, stateId, raw);
  }
}

/** Zero-dependency MessagePack codec matching `msgspec.msgpack` for `LiveStateClient`. */
export const defaultLiveStateCodec: LiveStateTransportCodec = {
  encode: encodeLiveStateDelta,
  decode: decodeLiveStateDelta,
};
