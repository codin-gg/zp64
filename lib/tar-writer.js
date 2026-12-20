import { Readable } from 'node:stream'
import { createGzip } from 'node:zlib'
import { ArchiveError, ERR_FINALIZED, ERR_PATH_TRAVERSAL } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { normalizeSource } from './chunk-queue.js'
import {
  TAR_BLOCK_SIZE,
  TYPE_FILE,
  TYPE_SYMLINK,
  TYPE_DIRECTORY,
  TYPE_PAX,
  encodeUstarHeader,
  buildPaxFields,
  encodePaxRecords
} from './tar-headers.js'

const encoder = new TextEncoder()
const ZERO_BLOCK = new Uint8Array(TAR_BLOCK_SIZE)
const EOF_TRAILER = new Uint8Array(TAR_BLOCK_SIZE * 2)

export class TarWriter extends Readable {
  #finalized = false
  #drainWaiter = null
  #gzip = null
  #gzipDone = null

  constructor (opts = {}) {
    super({
      highWaterMark: opts.highWaterMark ?? 65536,
      read: () => {
        this.#resumeDrain()
        if (this.#gzip && !this.#gzip.destroyed) this.#gzip.resume()
      }
    })
    this.on('close', () => this.#resumeDrain())

    if (opts.gzip) {
      const gz = createGzip(opts.zlibOpts)
      this.#gzip = gz
      const done = Promise.withResolvers()
      this.#gzipDone = done
      gz.on('data', (chunk) => {
        if (!this.push(chunk)) gz.pause()
      })
      gz.on('end', () => done.resolve())
      gz.on('error', (err) => {
        done.reject(err)
        this.destroy(err)
      })
    }
  }

  async add (path, source, opts = {}) {
    this.#assertOpen()
    const cleanPath = sanitizeArchivePath(path, { allowTrailingSlash: false })
    const mtime = opts.mtime instanceof Date ? opts.mtime : new Date()
    const mode = opts.mode ?? 0o644

    if (typeof source === 'string' || source instanceof Uint8Array) {
      const bytes = typeof source === 'string' ? encoder.encode(source) : source
      const size = BigInt(bytes.byteLength)
      await this.#emitHeaderWithPax({ ...opts, path: cleanPath, mode, size, mtime, typeflag: TYPE_FILE })
      await this.#writeRaw(bytes)
      await this.#writePadding(size)
      return
    }

    if (opts.size !== undefined) {
      const expected = BigInt(opts.size)
      await this.#emitHeaderWithPax({ ...opts, path: cleanPath, mode, size: expected, mtime, typeflag: TYPE_FILE })
      let written = 0n
      for await (const chunk of normalizeSource(source)) {
        written += BigInt(chunk.byteLength)
        await this.#writeRaw(chunk)
      }
      if (written !== expected) {
        throw new RangeError(`TAR stream byte count (${written}) did not match declared size (${expected})`)
      }
      await this.#writePadding(expected)
      return
    }

    const buffered = []
    let total = 0n
    for await (const chunk of normalizeSource(source)) {
      buffered.push(chunk)
      total += BigInt(chunk.byteLength)
    }
    await this.#emitHeaderWithPax({ ...opts, path: cleanPath, mode, size: total, mtime, typeflag: TYPE_FILE })
    for (const chunk of buffered) {
      await this.#writeRaw(chunk)
    }
    await this.#writePadding(total)
  }

  async addDirectory (path, opts = {}) {
    this.#assertOpen()
    const base = sanitizeArchivePath(path, { allowTrailingSlash: true })
    const cleanPath = base.endsWith('/') ? base : `${base}/`
    const mtime = opts.mtime instanceof Date ? opts.mtime : new Date()
    const mode = opts.mode ?? 0o755
    await this.#emitHeaderWithPax({ ...opts, path: cleanPath, mode, size: 0n, mtime, typeflag: TYPE_DIRECTORY })
  }

  async addSymlink (path, linkname, opts = {}) {
    this.#assertOpen()
    const cleanPath = sanitizeArchivePath(path, { allowTrailingSlash: false })
    if (typeof linkname !== 'string' || linkname.length === 0 || linkname.includes('\0')) {
      throw new ArchiveError('Symlink target must be a non-empty string without NUL bytes', ERR_PATH_TRAVERSAL)
    }
    const mtime = opts.mtime instanceof Date ? opts.mtime : new Date()
    const mode = opts.mode ?? 0o777
    await this.#emitHeaderWithPax({
      ...opts,
      path: cleanPath,
      linkname,
      mode,
      size: 0n,
      mtime,
      typeflag: TYPE_SYMLINK
    })
  }

  async finalize () {
    this.#assertOpen()
    this.#finalized = true
    await this.#writeRaw(EOF_TRAILER)
    if (this.#gzip) {
      this.#gzip.end()
      await this.#gzipDone.promise
    }
    this.push(null)
  }

  async [Symbol.asyncDispose] () {
    if (this.#gzip && !this.#gzip.destroyed) {
      this.#gzip.destroy()
      this.#gzipDone.resolve()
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
      throw new ArchiveError('Cannot write to finalized TarWriter', ERR_FINALIZED)
    }
  }

  #resumeDrain () {
    if (this.#drainWaiter !== null) {
      const waiter = this.#drainWaiter
      this.#drainWaiter = null
      waiter.resolve()
    }
  }

  async #emitHeaderWithPax (meta) {
    const pax = buildPaxFields(meta)
    if (pax !== null) {
      const paxBytes = encodePaxRecords(pax)
      const paxSize = BigInt(paxBytes.byteLength)
      await this.#writeRaw(encodeUstarHeader({
        path: 'PaxHeaders/entry',
        mode: 0o644,
        size: paxSize,
        mtime: meta.mtime,
        typeflag: TYPE_PAX
      }))
      await this.#writeRaw(paxBytes)
      await this.#writePadding(paxSize)
    }
    await this.#writeRaw(encodeUstarHeader(meta))
  }

  async #writePadding (size) {
    const rem = Number(size % BigInt(TAR_BLOCK_SIZE))
    if (rem > 0) {
      await this.#writeRaw(ZERO_BLOCK.subarray(0, TAR_BLOCK_SIZE - rem))
    }
  }

  async #writeRaw (chunk) {
    if (chunk.byteLength === 0 || this.destroyed) return
    if (this.#gzip) {
      if (!this.#gzip.write(chunk) && !this.#gzip.destroyed) {
        await new Promise((resolve, reject) => {
          this.#gzip.once('drain', resolve)
          this.#gzip.once('close', resolve)
          this.#gzip.once('error', reject)
        })
      }
      return
    }
    if (!this.push(chunk) && !this.destroyed) {
      const waiter = Promise.withResolvers()
      this.#drainWaiter = waiter
      await waiter.promise
    }
  }
}

export function createTarWriter (opts) {
  return new TarWriter(opts)
}

export function createTarGzWriter (zlibOpts = {}) {
  return new TarWriter({ gzip: true, zlibOpts })
}
