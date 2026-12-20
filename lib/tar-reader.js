import { createGunzip } from 'node:zlib'
import { ArchiveError, ERR_CORRUPT_ARCHIVE, ERR_PATH_TRAVERSAL } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { ChunkQueue, normalizeSource } from './chunk-queue.js'
import { StreamBufferReader } from './buffer-reader.js'
import {
  TAR_BLOCK_SIZE,
  TYPE_SYMLINK,
  TYPE_DIRECTORY,
  TYPE_PAX,
  TYPE_PAX_GLOBAL,
  isZeroBlock,
  decodeUstarHeader,
  decodePaxRecords
} from './tar-headers.js'

const CHUNK_LIMIT = 65536

export class TarEntry {
  #path
  #type
  #mode
  #mtime
  #size
  #linkname
  #reader
  #remaining
  #iterating = false

  constructor ({ path, type, mode, mtime, size, linkname = '', reader }) {
    this.#path = path
    this.#type = type
    this.#mode = mode
    this.#mtime = mtime
    this.#size = BigInt(size)
    this.#linkname = linkname
    this.#reader = reader
    this.#remaining = this.#size
  }

  get path () {
    return this.#path
  }

  get type () {
    return this.#type
  }

  get mode () {
    return this.#mode
  }

  get mtime () {
    return this.#mtime
  }

  get size () {
    return Number(this.#size)
  }

  get linkname () {
    return this.#linkname
  }

  get consumed () {
    return this.#remaining === 0n
  }

  async drain () {
    while (this.#remaining > 0n) {
      const step = this.#remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(this.#remaining)
      await this.#reader.skip(step)
      this.#remaining -= BigInt(step)
    }
  }

  async * [Symbol.asyncIterator] () {
    if (this.#iterating) {
      throw new Error('TarEntry stream is already being iterated')
    }
    this.#iterating = true
    try {
      while (this.#remaining > 0n) {
        const cap = this.#remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(this.#remaining)
        const step = this.#reader.bufferedLength > 0 ? Math.min(cap, this.#reader.bufferedLength) : cap
        const chunk = await this.#reader.readExact(step)
        this.#remaining -= BigInt(chunk.byteLength)
        yield chunk
      }
    } finally {
      this.#iterating = false
    }
  }

  async [Symbol.asyncDispose] () {
    await this.drain()
  }
}

function parsePaxSize (raw) {
  if (!/^[0-9]+$/.test(raw)) {
    throw new ArchiveError('Invalid PAX size override', ERR_CORRUPT_ARCHIVE)
  }
  return BigInt(raw)
}

function parsePaxMtime (raw) {
  const num = Number(raw)
  if (!Number.isFinite(num)) {
    throw new ArchiveError('Invalid PAX mtime override', ERR_CORRUPT_ARCHIVE)
  }
  return new Date(num * 1000)
}

function isAppleDoubleHeader (path, head) {
  const base = path.slice(path.lastIndexOf('/') + 1)
  if (!base.startsWith('._') || head === null || head.byteLength < 8) return false
  const view = new DataView(head.buffer, head.byteOffset, 8)
  return view.getUint32(0, false) === 0x00051607 && view.getUint32(4, false) === 0x00020000
}

function applyPax (target, records) {
  for (const [k, v] of Object.entries(records)) {
    if (v === '') delete target[k]
    else target[k] = v
  }
  return target
}

export async function * readTarEntries (asyncIterable, opts = {}) {
  const reader = new StreamBufferReader(asyncIterable)
  const globalPax = Object.create(null)
  let nextPax = Object.create(null)

  try {
    while (true) {
      if ((await reader.peek(1)) === null) break
      const block = await reader.readExact(TAR_BLOCK_SIZE)
      if (isZeroBlock(block)) break

      const header = decodeUstarHeader(block)
      if (header.typeflag === TYPE_PAX || header.typeflag === TYPE_PAX_GLOBAL) {
        const paxLen = Number(header.size)
        const paxBytes = await reader.readExact(paxLen)
        const pad = (TAR_BLOCK_SIZE - (paxLen % TAR_BLOCK_SIZE)) % TAR_BLOCK_SIZE
        if (pad > 0) await reader.skip(pad)
        const records = decodePaxRecords(paxBytes)
        if (header.typeflag === TYPE_PAX_GLOBAL) applyPax(globalPax, records)
        else Object.assign(nextPax, records)
        continue
      }

      const pax = applyPax(Object.assign(Object.create(null), globalPax), nextPax)
      nextPax = Object.create(null)
      const type = header.typeflag === TYPE_DIRECTORY
        ? 'directory'
        : header.typeflag === TYPE_SYMLINK ? 'symlink' : 'file'
      const rawPath = pax.path ?? header.path
      const linkname = pax.linkpath ?? header.linkname
      if (linkname.includes('\0')) {
        throw new ArchiveError('TAR symlink target contains NUL byte', ERR_PATH_TRAVERSAL)
      }
      const size = pax.size !== undefined ? parsePaxSize(pax.size) : header.size
      const mtime = pax.mtime !== undefined ? parsePaxMtime(pax.mtime) : header.mtime
      const clean = sanitizeArchivePath(rawPath, { allowTrailingSlash: type === 'directory' })
      const finalPath = type === 'directory' && !clean.endsWith('/') ? `${clean}/` : clean
      const payloadSize = type === 'file' ? size : 0n
      const rem = Number(payloadSize % BigInt(TAR_BLOCK_SIZE))
      const pad = rem > 0 ? TAR_BLOCK_SIZE - rem : 0

      if (!opts.includeAppleDouble && type === 'file' && payloadSize >= 8n) {
        if (isAppleDoubleHeader(finalPath, await reader.peek(8))) {
          await reader.skip(Number(payloadSize) + pad)
          continue
        }
      }

      const entry = new TarEntry({ path: finalPath, type, mode: header.mode, mtime, size: payloadSize, linkname, reader })
      yield entry
      await entry.drain()
      if (pad > 0) await reader.skip(pad)
    }
  } finally {
    await reader[Symbol.asyncDispose]()
  }
}

async function * gunzipChunks (asyncIterable, zlibOpts) {
  const gunzip = createGunzip(zlibOpts)
  const queue = new ChunkQueue()
  gunzip.on('data', (chunk) => queue.push(chunk))
  gunzip.on('end', () => queue.close())
  gunzip.on('close', () => queue.close())
  gunzip.on('error', (err) => {
    queue.fail(new ArchiveError(`Corrupt gzip stream: ${err.message}`, ERR_CORRUPT_ARCHIVE, { cause: err }))
  })

  const pump = (async () => {
    try {
      for await (const chunk of normalizeSource(asyncIterable)) {
        if (!gunzip.write(chunk) && !gunzip.destroyed) {
          await new Promise((resolve, reject) => {
            gunzip.once('drain', resolve)
            gunzip.once('error', reject)
          })
        }
      }
      if (!gunzip.destroyed) gunzip.end()
    } catch (err) {
      gunzip.destroy()
      queue.fail(err instanceof ArchiveError ? err : new ArchiveError(err.message, ERR_CORRUPT_ARCHIVE, { cause: err }))
    }
  })()

  try {
    yield * queue
    await pump
  } finally {
    if (!gunzip.destroyed) gunzip.destroy()
  }
}

export async function * readTarGzEntries (asyncIterable, opts = {}) {
  yield * readTarEntries(gunzipChunks(asyncIterable, opts.zlibOpts ?? opts), opts)
}
