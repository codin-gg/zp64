import { Readable } from 'node:stream'
import { createDeflateRaw, crc32 as computeCrc32 } from 'node:zlib'
import { ArchiveError, ERR_FINALIZED } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { ChunkQueue, normalizeSource } from './chunk-queue.js'
import { dateToDos, modeToExternalAttributes, encodeExtendedTimestamp } from './dos-time.js'
import {
  FLAG_DATA_DESCRIPTOR,
  FLAG_UTF8,
  METHOD_STORE,
  METHOD_DEFLATE,
  concatBytes,
  encodeZip64Extra,
  encodeLocalFileHeader,
  encodeZip64DataDescriptor,
  encodeCentralDirectoryHeader,
  encodeZip64Footer
} from './zip-headers.js'

const encoder = new TextEncoder()
const EMPTY = new Uint8Array(0)

export class ZipWriter extends Readable {
  #entries = []
  #offset = 0n
  #finalized = false
  #defaultLevel = 6
  #comment = EMPTY
  #drainWaiter = null
  #activeDeflate = null

  constructor (opts = {}) {
    super({
      highWaterMark: opts.highWaterMark ?? 65536,
      read: () => this.#resumeDrain()
    })
    if (opts.level !== undefined) this.#defaultLevel = opts.level
    if (opts.comment) this.#comment = encoder.encode(String(opts.comment))
    this.on('close', () => this.#resumeDrain())
  }

  get bytesWritten () {
    return this.#offset
  }

  get entryCount () {
    return this.#entries.length
  }

  async add (path, source, opts = {}) {
    this.#assertOpen()
    const cleanPath = sanitizeArchivePath(path, { allowTrailingSlash: false })
    const store = Boolean(opts.store) || opts.level === 0
    const method = store ? METHOD_STORE : METHOD_DEFLATE
    const level = opts.level ?? this.#defaultLevel
    const flags = FLAG_DATA_DESCRIPTOR | FLAG_UTF8
    const meta = this.#buildMeta(cleanPath, opts, flags, method, false)

    await this.#emit(encodeLocalFileHeader({ ...meta, extraBytes: meta.lfhExtra }))
    const stats = store ? await this.#streamStored(source) : await this.#streamDeflated(source, level)
    await this.#emit(encodeZip64DataDescriptor(stats))
    this.#entries.push({ ...meta, ...stats })
  }

  async addDirectory (path, opts = {}) {
    this.#assertOpen()
    const base = sanitizeArchivePath(path, { allowTrailingSlash: true })
    const cleanPath = base.endsWith('/') ? base : `${base}/`
    const meta = this.#buildMeta(cleanPath, opts, FLAG_UTF8, METHOD_STORE, true)

    await this.#emit(encodeLocalFileHeader({ ...meta, extraBytes: meta.lfhExtra, crc32: 0 }))
    this.#entries.push({ ...meta, crc32: 0, compressedSize: 0n, uncompressedSize: 0n })
  }

  async finalize () {
    this.#assertOpen()
    this.#finalized = true
    const cdOffset = this.#offset
    for (const entry of this.#entries) {
      const z64 = encodeZip64Extra({
        uncompressedSize: entry.uncompressedSize,
        compressedSize: entry.compressedSize,
        offset: entry.lfhOffset
      })
      await this.#emit(encodeCentralDirectoryHeader({ ...entry, extraBytes: concatBytes([z64, entry.tsExtra]) }))
    }
    const cdSize = this.#offset - cdOffset
    await this.#emit(encodeZip64Footer({
      entryCount: BigInt(this.#entries.length),
      cdSize,
      cdOffset,
      commentBytes: this.#comment
    }))
    this.push(null)
  }

  async [Symbol.asyncDispose] () {
    if (this.#activeDeflate && !this.#activeDeflate.destroyed) {
      this.#activeDeflate.destroy()
      this.#activeDeflate = null
    }
    this.#resumeDrain()
    if (!this.destroyed) {
      await new Promise((resolve) => {
        this.once('close', resolve)
        this.destroy()
      })
    }
  }

  #buildMeta (cleanPath, opts, flags, method, isDirectory) {
    const mtime = opts.mtime instanceof Date ? opts.mtime : new Date()
    const { dosTime, dosDate } = dateToDos(mtime)
    const tsExtra = encodeExtendedTimestamp(mtime)
    return {
      nameBytes: encoder.encode(cleanPath),
      commentBytes: opts.comment ? encoder.encode(String(opts.comment)) : EMPTY,
      tsExtra,
      lfhExtra: concatBytes([encodeZip64Extra(), tsExtra]),
      flags,
      method,
      dosTime,
      dosDate,
      lfhOffset: this.#offset,
      externalAttributes: modeToExternalAttributes(opts.mode, { isDirectory })
    }
  }

  #assertOpen () {
    if (this.#finalized) {
      throw new ArchiveError('Cannot write to finalized ZipWriter', ERR_FINALIZED)
    }
  }

  #resumeDrain () {
    if (this.#drainWaiter !== null) {
      const waiter = this.#drainWaiter
      this.#drainWaiter = null
      waiter.resolve()
    }
  }

  async #emit (chunk) {
    if (chunk.byteLength === 0 || this.destroyed) return
    this.#offset += BigInt(chunk.byteLength)
    if (!this.push(chunk) && !this.destroyed) {
      const waiter = Promise.withResolvers()
      this.#drainWaiter = waiter
      await waiter.promise
    }
  }

  async #streamStored (source) {
    let crc = 0
    let size = 0n
    for await (const chunk of normalizeSource(source)) {
      crc = computeCrc32(chunk, crc) >>> 0
      size += BigInt(chunk.byteLength)
      await this.#emit(chunk)
    }
    return { crc32: crc >>> 0, compressedSize: size, uncompressedSize: size }
  }

  async #streamDeflated (source, level) {
    const deflate = createDeflateRaw({ level })
    this.#activeDeflate = deflate
    const queue = new ChunkQueue()
    deflate.on('data', (chunk) => queue.push(chunk))
    deflate.on('end', () => queue.close())
    deflate.on('close', () => queue.close())
    deflate.on('error', (err) => queue.fail(err))

    let crc = 0
    let uncompressedSize = 0n
    let compressedSize = 0n
    const pump = (async () => {
      try {
        for await (const chunk of normalizeSource(source)) {
          crc = computeCrc32(chunk, crc) >>> 0
          uncompressedSize += BigInt(chunk.byteLength)
          if (!deflate.write(chunk) && !deflate.destroyed) {
            await new Promise((resolve, reject) => {
              deflate.once('drain', resolve)
              deflate.once('close', resolve)
              deflate.once('error', reject)
            })
          }
        }
        deflate.end()
      } catch (err) {
        deflate.destroy(err)
        queue.fail(err)
      }
    })()

    try {
      for await (const compChunk of queue) {
        compressedSize += BigInt(compChunk.byteLength)
        await this.#emit(compChunk)
      }
      await pump
    } finally {
      this.#activeDeflate = null
    }
    return { crc32: crc >>> 0, compressedSize, uncompressedSize }
  }
}

export function createZipWriter (opts) {
  return new ZipWriter(opts)
}
