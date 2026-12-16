import { Readable } from 'node:stream'
import { ArchiveError, ERR_FINALIZED } from './errors.js'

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
