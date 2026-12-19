import { createInflateRaw, crc32 as computeCrc32 } from 'node:zlib'
import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'
import { ChunkQueue } from './chunk-queue.js'
import { DD_SIG, decodeDataDescriptor } from './zip-headers.js'

const CHUNK_LIMIT = 65536

export function verifyEntryIntegrity (crc, compressedSize, uncompressedSize, expected) {
  if ((crc >>> 0) !== (expected.crc32 >>> 0)) {
    throw new ArchiveError('ZIP entry CRC32 verification failed', ERR_CORRUPT_ARCHIVE)
  }
  if (compressedSize !== expected.compressedSize || uncompressedSize !== expected.uncompressedSize) {
    throw new ArchiveError('ZIP entry size verification failed', ERR_CORRUPT_ARCHIVE)
  }
}

export async function readDataDescriptor (reader, isZip64) {
  const sigPeek = await reader.peek(4)
  if (sigPeek === null) {
    throw new ArchiveError('Unexpected EOF reading Data Descriptor', ERR_CORRUPT_ARCHIVE)
  }
  const sig = new DataView(sigPeek.buffer, sigPeek.byteOffset, 4).getUint32(0, true)
  const hasSignature = sig === DD_SIG
  const len = (hasSignature ? 4 : 0) + 4 + (isZip64 ? 16 : 8)
  const bytes = await reader.readExact(len)
  return decodeDataDescriptor(bytes, { zip64: isZip64, hasSignature })
}

export async function * streamKnownStored (reader, size, expectedCrc) {
  let remaining = BigInt(size)
  let crc = 0
  while (remaining > 0n) {
    const cap = remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(remaining)
    const step = reader.bufferedLength > 0 ? Math.min(cap, reader.bufferedLength) : cap
    const chunk = await reader.readExact(step)
    remaining -= BigInt(chunk.byteLength)
    crc = computeCrc32(chunk, crc) >>> 0
    yield chunk
  }
  verifyEntryIntegrity(crc, BigInt(size), BigInt(size), {
    crc32: expectedCrc,
    compressedSize: BigInt(size),
    uncompressedSize: BigInt(size)
  })
}

export async function * streamKnownDeflated (reader, compressedSize, uncompressedSize, expectedCrc) {
  const inflate = createInflateRaw()
  const queue = new ChunkQueue()
  inflate.on('data', (chunk) => queue.push(chunk))
  inflate.on('end', () => queue.close())
  inflate.on('close', () => queue.close())
  inflate.on('error', (err) => {
    queue.fail(new ArchiveError(`Corrupt deflate data: ${err.message}`, ERR_CORRUPT_ARCHIVE, { cause: err }))
  })

  const pump = (async () => {
    let remaining = BigInt(compressedSize)
    try {
      while (remaining > 0n) {
        const cap = remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(remaining)
        const step = reader.bufferedLength > 0 ? Math.min(cap, reader.bufferedLength) : cap
        const chunk = await reader.readExact(step)
        remaining -= BigInt(chunk.byteLength)
        if (!inflate.write(chunk) && !inflate.destroyed) {
          await new Promise((resolve, reject) => {
            inflate.once('drain', resolve)
            inflate.once('error', reject)
          })
        }
      }
      inflate.end()
    } catch (err) {
      inflate.destroy()
      queue.fail(err instanceof ArchiveError ? err : new ArchiveError(err.message, ERR_CORRUPT_ARCHIVE, { cause: err }))
    }
  })()

  let crc = 0
  let actualUncomp = 0n
  try {
    for await (const out of queue) {
      crc = computeCrc32(out, crc) >>> 0
      actualUncomp += BigInt(out.byteLength)
      yield out
    }
    await pump
  } finally {
    if (!inflate.destroyed) inflate.destroy()
  }

  verifyEntryIntegrity(crc, BigInt(compressedSize), actualUncomp, {
    crc32: expectedCrc,
    compressedSize: BigInt(compressedSize),
    uncompressedSize: BigInt(uncompressedSize)
  })
}

export async function * streamBit3Deflated (reader, isZip64) {
  const inflate = createInflateRaw()
  const queue = new ChunkQueue()
  inflate.on('data', (chunk) => queue.push(chunk))
  inflate.on('end', () => queue.close())
  inflate.on('close', () => queue.close())
  inflate.on('error', (err) => {
    queue.fail(new ArchiveError(`Corrupt deflate data: ${err.message}`, ERR_CORRUPT_ARCHIVE, { cause: err }))
  })

  const pump = (async () => {
    try {
      while (!queue.closed) {
        const head = await reader.peekChunk()
        if (head === null) {
          throw new ArchiveError('Unexpected EOF in Bit-3 deflate stream', ERR_CORRUPT_ARCHIVE)
        }
        const slice = head.byteLength > CHUNK_LIMIT ? head.subarray(0, CHUNK_LIMIT) : head
        const before = inflate.bytesWritten
        await new Promise((resolve, reject) => {
          inflate.write(slice, (err) => (err ? reject(err) : resolve()))
        })
        const consumed = inflate.bytesWritten - before
        if (consumed > 0) await reader.skip(consumed)
      }
    } catch (err) {
      inflate.destroy()
      queue.fail(err instanceof ArchiveError ? err : new ArchiveError(err.message, ERR_CORRUPT_ARCHIVE, { cause: err }))
    }
  })()

  let crc = 0
  let uncompressedSize = 0n
  try {
    for await (const out of queue) {
      crc = computeCrc32(out, crc) >>> 0
      uncompressedSize += BigInt(out.byteLength)
      yield out
    }
    await pump
  } finally {
    if (!inflate.destroyed) inflate.destroy()
  }

  const dd = await readDataDescriptor(reader, isZip64)
  verifyEntryIntegrity(crc, BigInt(inflate.bytesWritten), uncompressedSize, dd)
}

export async function * streamBit3Stored (reader, isZip64, nextSigs) {
  const ddLen = isZip64 ? 24 : 16
  let crc = 0
  let total = 0n

  while (true) {
    const pos = await reader.indexOfSignature(DD_SIG, { maxBytes: CHUNK_LIMIT })
    if (pos === -1) {
      if (reader.bufferedLength > 3) {
        const safe = await reader.readExact(reader.bufferedLength - 3)
        crc = computeCrc32(safe, crc) >>> 0
        total += BigInt(safe.byteLength)
        yield safe
        continue
      }
      throw new ArchiveError('Unexpected EOF before stored Data Descriptor', ERR_CORRUPT_ARCHIVE)
    }

    if (pos > 0) {
      const prefix = await reader.readExact(pos)
      crc = computeCrc32(prefix, crc) >>> 0
      total += BigInt(prefix.byteLength)
      yield prefix
    }

    const lookahead = await reader.peek(ddLen + 4)
    if (lookahead !== null) {
      const dd = decodeDataDescriptor(lookahead.subarray(0, ddLen), { zip64: isZip64, hasSignature: true })
      const nextSig = new DataView(lookahead.buffer, lookahead.byteOffset + ddLen, 4).getUint32(0, true)
      if (nextSigs.has(nextSig) && total === dd.compressedSize && total === dd.uncompressedSize) {
        verifyEntryIntegrity(crc, total, total, dd)
        await reader.skip(ddLen)
        return
      }
    }

    const literal = await reader.readExact(4)
    crc = computeCrc32(literal, crc) >>> 0
    total += 4n
    yield literal
  }
}
