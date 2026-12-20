import { ArchiveError, ERR_CORRUPT_ARCHIVE, ERR_UNSUPPORTED_METHOD, ERR_LIMIT_EXCEEDED } from './errors.js'
import { sanitizeArchivePath } from './path.js'
import { StreamBufferReader } from './buffer-reader.js'
import { dosToDate, decodeExtendedTimestamp } from './dos-time.js'
import {
  LFH_SIG,
  CDH_SIG,
  ZIP64_EOCD_SIG,
  EOCD_SIG,
  FLAG_ENCRYPTED,
  FLAG_DATA_DESCRIPTOR,
  METHOD_STORE,
  METHOD_DEFLATE,
  UINT32_MAX,
  decodeLocalFileHeader,
  decodeZip64Extra
} from './zip-headers.js'
import {
  streamKnownStored,
  streamKnownDeflated,
  streamBit3Deflated,
  streamBit3Stored
} from './zip-payload.js'

const decoder = new TextDecoder('utf-8', { fatal: false })

export class ZipEntry {
  #path
  #type
  #mode
  #mtime
  #sourceFactory
  #iterator = null
  #iterating = false
  #done = false

  constructor ({ path, type, mode, mtime, sourceFactory }) {
    this.#path = path
    this.#type = type
    this.#mode = mode
    this.#mtime = mtime
    this.#sourceFactory = sourceFactory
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

  get consumed () {
    return this.#done
  }

  async drain () {
    if (this.#done) return
    if (this.#iterator === null) {
      this.#iterator = this.#sourceFactory()[Symbol.asyncIterator]()
    }
    while (true) {
      const { done } = await this.#iterator.next()
      if (done) break
    }
    this.#done = true
  }

  async * [Symbol.asyncIterator] () {
    if (this.#done) return
    if (this.#iterating || this.#iterator !== null) {
      throw new Error('ZipEntry stream has already been iterated')
    }
    this.#iterating = true
    this.#iterator = this.#sourceFactory()[Symbol.asyncIterator]()
    try {
      while (true) {
        const { value, done } = await this.#iterator.next()
        if (done) {
          this.#done = true
          break
        }
        yield value
      }
    } finally {
      this.#iterating = false
    }
  }

  async abort () {
    if (this.#done) return
    this.#done = true
    if (this.#iterator !== null && typeof this.#iterator.return === 'function') {
      await this.#iterator.return().catch(() => {})
    }
  }

  async [Symbol.asyncDispose] () {
    await this.drain()
  }
}

export async function * readZipEntries (asyncIterable, opts = {}) {
  const reader = new StreamBufferReader(asyncIterable)
  const maxEntries = opts.maxEntries ?? Infinity
  const byteCap = opts.maxUncompressedBytes !== undefined && opts.maxUncompressedBytes !== Infinity
    ? BigInt(opts.maxUncompressedBytes)
    : null
  let entryCount = 0
  let totalUncompressed = 0n
  let currentEntry = null
  try {
    while (true) {
      opts.signal?.throwIfAborted()
      const sigBytes = await reader.peek(4)
      if (sigBytes === null) {
        throw new ArchiveError('Unexpected EOF before ZIP Central Directory', ERR_CORRUPT_ARCHIVE)
      }
      const sig = new DataView(sigBytes.buffer, sigBytes.byteOffset, 4).getUint32(0, true)
      if (sig === CDH_SIG || sig === ZIP64_EOCD_SIG || sig === EOCD_SIG) break
      if (sig !== LFH_SIG) {
        throw new ArchiveError(`Unexpected ZIP header signature: 0x${sig.toString(16)}`, ERR_CORRUPT_ARCHIVE)
      }

      const lfh = decodeLocalFileHeader(await reader.readExact(30))
      if ((lfh.flags & FLAG_ENCRYPTED) !== 0) {
        throw new ArchiveError('Encrypted ZIP entries are not supported', ERR_UNSUPPORTED_METHOD)
      }
      if (lfh.method !== METHOD_STORE && lfh.method !== METHOD_DEFLATE) {
        throw new ArchiveError(`Unsupported ZIP compression method: ${lfh.method}`, ERR_UNSUPPORTED_METHOD)
      }

      const nameBytes = await reader.readExact(lfh.fileNameLength)
      const extraBytes = await reader.readExact(lfh.extraLength)
      const rawPath = decoder.decode(nameBytes)
      const isDir = rawPath.endsWith('/')
      const cleanPath = sanitizeArchivePath(rawPath, { allowTrailingSlash: true })
      const z64 = decodeZip64Extra(extraBytes, {
        needUncompressed: lfh.uncompressedSize === UINT32_MAX,
        needCompressed: lfh.compressedSize === UINT32_MAX
      })
      const mtime = decodeExtendedTimestamp(extraBytes) ?? dosToDate(lfh.dosTime, lfh.dosDate)
      const hasDD = (lfh.flags & FLAG_DATA_DESCRIPTOR) !== 0
      const compSize = lfh.compressedSize === UINT32_MAX && z64.compressedSize !== null
        ? z64.compressedSize
        : BigInt(lfh.compressedSize)
      const uncompSize = lfh.uncompressedSize === UINT32_MAX && z64.uncompressedSize !== null
        ? z64.uncompressedSize
        : BigInt(lfh.uncompressedSize)

      if (++entryCount > maxEntries) {
        throw new ArchiveError(`Archive exceeds maxEntries limit (${maxEntries})`, ERR_LIMIT_EXCEEDED)
      }
      if (!hasDD && byteCap !== null && totalUncompressed + uncompSize > byteCap) {
        throw new ArchiveError('Archive exceeds maxUncompressedBytes limit', ERR_LIMIT_EXCEEDED)
      }

      const rawFactory = createPayloadFactory(reader, lfh, hasDD, z64.hasZip64, compSize, uncompSize)
      const sourceFactory = async function * () {
        for await (const chunk of rawFactory()) {
          totalUncompressed += BigInt(chunk.byteLength)
          if (byteCap !== null && totalUncompressed > byteCap) {
            throw new ArchiveError('Archive exceeds maxUncompressedBytes limit', ERR_LIMIT_EXCEEDED)
          }
          yield chunk
        }
      }
      currentEntry = new ZipEntry({
        path: cleanPath,
        type: isDir ? 'directory' : 'file',
        mode: isDir ? 0o755 : 0o644,
        mtime,
        sourceFactory
      })
      yield currentEntry
      await currentEntry.drain()
      currentEntry = null
    }
  } finally {
    await reader[Symbol.asyncDispose]()
    if (currentEntry !== null) await currentEntry.abort()
  }
}

function createPayloadFactory (reader, lfh, hasDD, isZip64, compSize, uncompSize) {
  if (!hasDD && lfh.method === METHOD_STORE) {
    return () => streamKnownStored(reader, compSize, lfh.crc32)
  }
  if (!hasDD && lfh.method === METHOD_DEFLATE) {
    return () => streamKnownDeflated(reader, compSize, uncompSize, lfh.crc32)
  }
  if (hasDD && lfh.method === METHOD_DEFLATE) {
    return () => streamBit3Deflated(reader, isZip64)
  }
  return () => streamBit3Stored(reader, isZip64)
}
