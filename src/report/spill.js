import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { open, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { requireEvidence } from '../errors.js';

// A spill part stores report rows as length-prefixed JSON records in a data
// file, plus a sorted index of [seq, offset, length] u32 triples. Row payloads
// stay on disk; only the compact index lives in memory.
const TRIPLE = 12;

// Maximum bytes of encoded rows allowed to wait in the write queue. Once the
// queue crosses this, the producer awaits the in-flight chain, bounding the
// retained ArrayBuffers regardless of how many rows are observed.
const MAX_PENDING_BYTES = 1024 * 1024;

class GrowableU32 {
  #size = 0;

  constructor(capacity = 256) {
    this.words = new Uint32Array(capacity);
  }

  get length() {
    return this.#size;
  }

  at(index) {
    return this.words[index];
  }

  push(value) {
    if (this.#size === this.words.length) {
      const grown = new Uint32Array(this.words.length * 2);
      grown.set(this.words);
      this.words = grown;
    }
    this.words[this.#size] = value;
    this.#size += 1;
  }
}

export class SpillPart {
  #handle;
  #path;
  #indexPath;
  #offset = 0;
  #seq = new GrowableU32();
  #offsets = new GrowableU32();
  #lengths = new GrowableU32();
  #hasher = createHash('sha256');
  #finalized = false;
  #index = null;
  #digest = null;
  // Serialized write chain. Replay emits rows synchronously, so appends arrive
  // without an await; the chain keeps writes ordered while pendingBytes bounds
  // how much encoded data may be buffered ahead of the file descriptor.
  #chain = Promise.resolve();
  #pendingBytes = 0;
  // Producers waiting for the in-flight queue to drain below the threshold.
  #waiters = [];

  #releaseWaiters(error) {
    const waiting = this.#waiters;
    this.#waiters = [];
    for (const { resolve, reject } of waiting) {
      if (error) reject(error);
      else resolve();
    }
  }

  constructor(stagingDir, name) {
    this.name = name;
    this.#path = join(stagingDir, name + '.rows');
    this.#indexPath = join(stagingDir, name + '.index');
    this.dataPath = this.#path;
    this.indexPath = this.#indexPath;
  }

  async open() {
    this.#handle = await open(this.#path, 'wx', 0o600);
  }

  async publish(targetDir) {
    requireEvidence(this.#finalized, 'REPORT_SIZE', 'Spill part must be finalized before publishing');
    const dataTarget = join(targetDir, this.name + '.rows');
    const indexTarget = join(targetDir, this.name + '.index');
    await rename(this.#path, dataTarget);
    await rename(this.#indexPath, indexTarget);
    this.dataPath = dataTarget;
    this.indexPath = indexTarget;
    return { dataPath: dataTarget, indexPath: indexTarget, digest: this.#digest };
  }

  // Enqueues a row. Resolves once the row is durably part of the write chain;
  // when the buffered queue is large, the returned promise only resolves after
  // enough writes have drained, giving the producer backpressure.
  append(seq, row) {
    requireEvidence(!this.#finalized, 'REPORT_SIZE', 'Spill part was already finalized');
    const payload = Buffer.from(JSON.stringify(row), 'utf8');
    requireEvidence(payload.length <= 0xffffffff, 'REPORT_SIZE', 'Report row is too large to index');
    requireEvidence(this.#offset <= 0xffffffff - payload.length - 4, 'REPORT_SIZE', 'Spill part exceeds its indexable size');
    const recordOffset = this.#offset;
    const header = Buffer.alloc(4);
    header.writeUInt32LE(payload.length, 0);
    const recordBytes = header.length + payload.length;
    this.#seq.push(seq);
    this.#offsets.push(recordOffset);
    this.#lengths.push(payload.length);
    this.#offset = recordOffset + recordBytes;
    this.#pendingBytes += recordBytes;
    const overLimit = this.#pendingBytes >= MAX_PENDING_BYTES;
    // A producer waits only when the buffered queue is already at capacity.
    const gate = overLimit ? new Promise((resolve, reject) => {
      this.#waiters.push({ resolve, reject });
    }) : null;
    this.#chain = this.#chain
      .then(async () => {
        await this.#handle.write(header);
        await this.#handle.write(payload);
        this.#hasher.update(header);
        this.#hasher.update(payload);
        this.#pendingBytes -= recordBytes;
        if (this.#pendingBytes < MAX_PENDING_BYTES && this.#waiters.length) {
          this.#releaseWaiters(null);
        }
      })
      .catch(error => {
        if (this.#waiters.length) this.#releaseWaiters(error);
        throw error;
      });
    return gate ?? this.#chain;
  }

  get rowCount() {
    return this.#seq.length;
  }

  get bytes() {
    return this.#offset;
  }

  // Sorts by sequence with stable insertion order, then writes the index file.
  // The data file keeps insertion order (rows are read back through the index).
  async finalize() {
    requireEvidence(!this.#finalized, 'REPORT_SIZE', 'Spill part was already finalized');
    await this.#chain;
    await this.#handle.sync();
    await this.#handle.close();
    this.#handle = null;
    const order = Array.from({ length: this.#seq.length }, (_, i) => i);
    order.sort((left, right) =>
      (this.#seq.at(left) - this.#seq.at(right)) || (left - right));
    const indexBytes = Buffer.alloc(order.length * TRIPLE);
    for (let i = 0; i < order.length; i += 1) {
      const origin = order[i];
      indexBytes.writeUInt32LE(this.#seq.at(origin), i * TRIPLE);
      indexBytes.writeUInt32LE(this.#offsets.at(origin), i * TRIPLE + 4);
      indexBytes.writeUInt32LE(this.#lengths.at(origin), i * TRIPLE + 8);
    }
    const indexHandle = await open(this.#indexPath, 'wx', 0o600);
    try {
      await indexHandle.writeFile(indexBytes);
      await indexHandle.sync();
    } finally {
      await indexHandle.close();
    }
    this.#index = indexBytes;
    this.#finalized = true;
    this.#digest = this.#hasher.digest('hex');
    return { rows: order.length, dataBytes: this.#offset, digest: this.#digest };
  }

  // Async iteration in indexed (sequence) order, one decoded row at a time.
  async *rows() {
    requireEvidence(this.#finalized, 'REPORT_SIZE', 'Spill part must be finalized before reading');
    const handle = await open(this.#path, 'r');
    try {
      const header = Buffer.alloc(4);
      for (let i = 0; i < this.#index.length / TRIPLE; i += 1) {
        const offset = this.#index.readUInt32LE(i * TRIPLE + 4);
        const length = this.#index.readUInt32LE(i * TRIPLE + 8);
        const readHeader = await handle.read(header, 0, 4, offset);
        requireEvidence(readHeader.bytesRead === 4 && header.readUInt32LE(0) === length,
          'ARCHIVE_PART', 'Spill part data is not readable as recorded');
        const payload = Buffer.alloc(length);
        const readPayload = await handle.read(payload, 0, length, offset + 4);
        requireEvidence(readPayload.bytesRead === length, 'ARCHIVE_PART', 'Spill part row is truncated');
        yield JSON.parse(payload.toString('utf8'));
      }
    } finally {
      await handle.close();
    }
  }

  async remove() {
    await this.close();
    await rm(this.#path, { force: true });
    await rm(this.#indexPath, { force: true });
  }

  // Closes the write handle, tolerating a failure in an in-flight write so an
  // aborted ingest never leaks a file descriptor into garbage collection.
  async close() {
    if (!this.#handle) return;
    try {
      await this.#chain.catch(() => {});
      await this.#handle.close();
    } catch {
      // The handle may already be closed (for example after finalize()).
    } finally {
      this.#handle = null;
    }
  }
}

// Reads a committed part back, verifying its digest on open and serving rows
// by sorted index position without loading the whole part into memory.
export class PartReader {
  #handle;
  #index;
  #digest;
  #path;

  constructor(path) {
    this.#path = path;
  }

  get digest() {
    return this.#digest;
  }

  get length() {
    return this.#index.length / TRIPLE;
  }

  async open() {
    this.#handle = await open(this.#path + '.rows', 'r');
    this.#index = await this.#readIndexFile(this.#path + '.index');
    await this.#verifyData();
    return this;
  }

  async #readIndexFile(path) {
    const handle = await open(path, 'r');
    try {
      const info = await handle.stat();
      requireEvidence(info.isFile() && info.size % TRIPLE === 0,
        'ARCHIVE_FORMAT', 'Archive part index has an invalid shape');
      const bytes = Buffer.alloc(info.size);
      if (info.size > 0) {
        const result = await handle.read(bytes, 0, bytes.length, 0);
        requireEvidence(result.bytesRead === bytes.length, 'ARCHIVE_PART', 'Archive part index is truncated');
      }
      return bytes;
    } finally {
      await handle.close();
    }
  }

  async #verifyData() {
    const hash = createHash('sha256');
    const stream = createReadStream(this.#path + '.rows', { highWaterMark: 512 * 1024 });
    for await (const chunk of stream) hash.update(chunk);
    this.#digest = hash.digest('hex');
  }

  seqAt(position) {
    return this.#index.readUInt32LE(position * TRIPLE);
  }

  async rowAt(position) {
    const offset = this.#index.readUInt32LE(position * TRIPLE + 4);
    const length = this.#index.readUInt32LE(position * TRIPLE + 8);
    const header = Buffer.alloc(4);
    const head = await this.#handle.read(header, 0, 4, offset);
    requireEvidence(head.bytesRead === 4 && header.readUInt32LE(0) === length,
      'ARCHIVE_PART', 'Archive part data is not readable as recorded');
    const payload = Buffer.alloc(length);
    const body = await this.#handle.read(payload, 0, length, offset + 4);
    requireEvidence(body.bytesRead === length, 'ARCHIVE_PART', 'Archive part row is truncated');
    return JSON.parse(payload.toString('utf8'));
  }

  // Streams rows in indexed (sequence) order for canonical digesting.
  async *[Symbol.asyncIterator]() {
    for (let position = 0; position < this.length; position += 1) {
      yield await this.rowAt(position);
    }
  }

  async close() {
    await this.#handle?.close();
    this.#handle = null;
  }
}
