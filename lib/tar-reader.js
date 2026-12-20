import { createGunzip } from 'node:zlib'
import { ArchiveError, ERR_CORRUPT_ARCHIVE, ERR_PATH_TRAVERSAL, ERR_LIMIT_EXCEEDED } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { ChunkQueue, normalizeSource, waitStreamDrain } from './chunk-queue.js'
import { StreamBufferReader } from './buffer-reader.js'
import {
  TAR_BLOCK_SIZE, TYPE_HARDLINK, TYPE_SYMLINK, TYPE_DIRECTORY, TYPE_PAX,
  TYPE_PAX_GLOBAL, TYPE_GNU_LONGNAME, TYPE_GNU_LONGLINK, isZeroBlock, decodeUstarHeader, decodePaxRecords
} from './tar-headers.js'

const CHUNK_LIMIT = 65536
const decoder = new TextDecoder('utf-8', { fatal: false })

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

  get path () { return this.#path }
  get type () { return this.#type }
  get mode () { return this.#mode }
  get mtime () { return this.#mtime }
  get size () { return Number(this.#size) }
  get linkname () { return this.#linkname }
  get consumed () { return this.#remaining === 0n }

  async drain () {
    while (this.#remaining > 0n) {
      const step = this.#remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(this.#remaining)
      await this.#reader.skip(step)
      this.#remaining -= BigInt(step)
    }
  }

  async * [Symbol.asyncIterator] () {
    if (this.#iterating) throw new Error('TarEntry stream is already being iterated')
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
  if (!/^[0-9]+$/.test(raw)) throw new ArchiveError('Invalid PAX size override', ERR_CORRUPT_ARCHIVE)
  return BigInt(raw)
}

function parsePaxMtime (raw) {
  const num = Number(raw)
  if (!Number.isFinite(num)) throw new ArchiveError('Invalid PAX mtime override', ERR_CORRUPT_ARCHIVE)
  return new Date(num * 1000)
}

function applyPax (target, records) {
  for (const [k, v] of Object.entries(records)) {
    if (v === '') delete target[k]
    else target[k] = v
  }
  return target
}

async function readPaddedBlocks (reader, byteLen) {
  const bytes = await reader.readExact(byteLen)
  const pad = (TAR_BLOCK_SIZE - (byteLen % TAR_BLOCK_SIZE)) % TAR_BLOCK_SIZE
  if (pad > 0) await reader.skip(pad)
  return bytes
}

function decodeGnuText (bytes) {
  let end = bytes.byteLength
  while (end > 0 && bytes[end - 1] === 0) end--
  return decoder.decode(bytes.subarray(0, end))
}

function isAppleDoubleHeader (path, head) {
  const base = path.slice(path.lastIndexOf('/') + 1)
  if (!base.startsWith('._') || head === null || head.byteLength < 8) return false
  const view = new DataView(head.buffer, head.byteOffset, 8)
  return view.getUint32(0, false) === 0x00051607 && view.getUint32(4, false) === 0x00020000
}

function resolveEntryType (typeflag) {
  if (typeflag === TYPE_DIRECTORY) return 'directory'
  if (typeflag === TYPE_SYMLINK) return 'symlink'
  if (typeflag === TYPE_HARDLINK) return 'hardlink'
  return 'file'
}

export async function * readTarEntries (asyncIterable, opts = {}) {
  const reader = new StreamBufferReader(asyncIterable)
  const maxEntries = opts.maxEntries ?? Infinity
  const byteCap = opts.maxUncompressedBytes !== undefined && opts.maxUncompressedBytes !== Infinity ? BigInt(opts.maxUncompressedBytes) : null
  let entryCount = 0
  let totalBytes = 0n
  const globalPax = Object.create(null)
  let nextPax = Object.create(null)
  let gnuPath = null
  let gnuLink = null

  try {
    while (true) {
      if ((await reader.peek(1)) === null) break
      const block = await reader.readExact(TAR_BLOCK_SIZE)
      if (isZeroBlock(block)) break

      const header = decodeUstarHeader(block)
      if (header.typeflag === TYPE_PAX || header.typeflag === TYPE_PAX_GLOBAL) {
        const records = decodePaxRecords(await readPaddedBlocks(reader, Number(header.size)))
        if (header.typeflag === TYPE_PAX_GLOBAL) applyPax(globalPax, records)
        else Object.assign(nextPax, records)
        continue
      }
      if (header.typeflag === TYPE_GNU_LONGNAME || header.typeflag === TYPE_GNU_LONGLINK) {
        const text = decodeGnuText(await readPaddedBlocks(reader, Number(header.size)))
        if (header.typeflag === TYPE_GNU_LONGNAME) gnuPath = text
        else gnuLink = text
        continue
      }

      const pax = applyPax(Object.assign(Object.create(null), globalPax), nextPax)
      nextPax = Object.create(null)
      const type = resolveEntryType(header.typeflag)
      const rawPath = pax.path ?? gnuPath ?? header.path
      const rawLink = pax.linkpath ?? gnuLink ?? header.linkname
      gnuPath = null
      gnuLink = null
      if (rawLink.includes('\0')) throw new ArchiveError('TAR link target contains NUL byte', ERR_PATH_TRAVERSAL)
      const linkname = type === 'hardlink' ? sanitizeArchivePath(rawLink) : rawLink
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

      if (++entryCount > maxEntries) throw new ArchiveError(`Archive exceeds maxEntries limit (${maxEntries})`, ERR_LIMIT_EXCEEDED)
      totalBytes += payloadSize
      if (byteCap !== null && totalBytes > byteCap) throw new ArchiveError('Archive exceeds maxUncompressedBytes limit', ERR_LIMIT_EXCEEDED)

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
        if (!gunzip.write(chunk) && !gunzip.destroyed) await waitStreamDrain(gunzip)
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
    if (asyncIterable && typeof asyncIterable.destroy === 'function' && !asyncIterable.destroyed) asyncIterable.destroy()
  }
}

export async function * readTarGzEntries (asyncIterable, opts = {}) {
  yield * readTarEntries(gunzipChunks(asyncIterable, opts.zlibOpts ?? opts), opts)
}
