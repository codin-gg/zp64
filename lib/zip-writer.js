import { Readable } from 'node:stream'
import { createDeflateRaw, crc32 as computeCrc32 } from 'node:zlib'
import { ArchiveError, ERR_FINALIZED } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { ChunkQueue } from './chunk-queue.js'
import { dateToDos, modeToExternalAttributes, encodeExtendedTimestamp } from './dos-time.js'
import {
  FLAG_DATA_DESCRIPTOR,
  FLAG_UTF8,
  METHOD_STORE,
  METHOD_DEFLATE,
  concatBytes,
  encodeZip64Extra,
  encodeLocalFileHeader,
  encodeZip64DataDescriptor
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
      read: () => {
        this.#resumeDrain()
      }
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
    const mtime = opts.mtime instanceof Date ? opts.mtime : new Date()
    const nameBytes = encoder.encode(cleanPath)
    const commentBytes = opts.comment ? encoder.encode(String(opts.comment)) : EMPTY
    const { dosTime, dosDate } = dateToDos(mtime)
    const tsExtra = encodeExtendedTimestamp(mtime)
    const lfhExtra = concatBytes([encodeZip64Extra(), tsExtra])
    const flags = FLAG_DATA_DESCRIPTOR | FLAG_UTF8
    const lfhOffset = this.#offset

    await this.#emit(encodeLocalFileHeader({
      nameBytes,
      extraBytes: lfhExtra,
      flags,
      method,
      dosTime,
      dosDate
    }))

    const stats = store
      ? await this.#streamStored(source)
      : await this.#streamDeflated(source, level)

    await this.#emit(encodeZip64DataDescriptor(stats))

    this.#entries.push({
      nameBytes,
      commentBytes,
      tsExtra,
      flags,
      method,
      dosTime,
      dosDate,
      crc32: stats.crc32,
      compressedSize: stats.compressedSize,
      uncompressedSize: stats.uncompressedSize,
      lfhOffset,
      externalAttributes: modeToExternalAttributes(opts.mode, { isDirectory: false })
    })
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
    const canContinue = this.push(chunk)
    if (!canContinue && !this.destroyed) {
      const waiter = Promise.withResolvers()
      this.#drainWaiter = waiter
      await waiter.promise
    }
  }

  async #streamStored (source) {
    let crc = 0
    let size = 0n
    for await (const chunk of this.#toAsyncChunks(source)) {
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
    deflate.on('error', (err) => queue.fail(err))

    let crc = 0
    let uncompressedSize = 0n
    let compressedSize = 0n

    const pump = (async () => {
      try {
        for await (const chunk of this.#toAsyncChunks(source)) {
          crc = computeCrc32(chunk, crc) >>> 0
          uncompressedSize += BigInt(chunk.byteLength)
          if (!deflate.write(chunk) && !deflate.destroyed) {
            await new Promise((resolve, reject) => {
              deflate.once('drain', resolve)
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

  async * #toAsyncChunks (source) {
    if (typeof source === 'string') {
      const bytes = encoder.encode(source)
      if (bytes.byteLength > 0) yield bytes
      return
    }
    if (source instanceof Uint8Array) {
      if (source.byteLength > 0) yield source
      return
    }
    if (source && (typeof source[Symbol.asyncIterator] === 'function' || typeof source[Symbol.iterator] === 'function')) {
      for await (const piece of source) {
        const bytes = typeof piece === 'string' ? encoder.encode(piece) : piece
        if (!(bytes instanceof Uint8Array)) {
          throw new TypeError('Entry stream chunks must be Uint8Array, Buffer, or string')
        }
        if (bytes.byteLength > 0) yield bytes
      }
      return
    }
    throw new TypeError('Entry source must be string, Uint8Array, Buffer, or Iterable/AsyncIterable')
  }
}

export function createZipWriter (opts) {
  return new ZipWriter(opts)
}
