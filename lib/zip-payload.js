import { createInflateRaw, crc32 as computeCrc32 } from 'node:zlib'
import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'
import { ChunkQueue } from './chunk-queue.js'
import { LFH_SIG, DD_SIG, CDH_SIG, decodeDataDescriptor } from './zip-headers.js'

const CHUNK_LIMIT = 65536
const PK_MAGIC = new Uint8Array([0x50, 0x4b])

function isNextHeaderSig (sig) {
  return sig === LFH_SIG || sig === CDH_SIG
}

function createInflateQueue () {
  const inflate = createInflateRaw()
  const queue = new ChunkQueue()
  inflate.on('data', (chunk) => queue.push(chunk))
  inflate.on('end', () => queue.close())
  inflate.on('close', () => queue.close())
  inflate.on('error', (err) => {
    queue.fail(new ArchiveError(`Corrupt deflate data: ${err.message}`, ERR_CORRUPT_ARCHIVE, { cause: err }))
  })
  return { inflate, queue }
}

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
  if (sigPeek === null) throw new ArchiveError('Unexpected EOF reading Data Descriptor', ERR_CORRUPT_ARCHIVE)
  const hasSignature = new DataView(sigPeek.buffer, sigPeek.byteOffset, 4).getUint32(0, true) === DD_SIG
  const len = (hasSignature ? 4 : 0) + 4 + (isZip64 ? 16 : 8)
  return decodeDataDescriptor(await reader.readExact(len), { zip64: isZip64, hasSignature })
}

async function verifyBit3DeflateDescriptor (reader, isZip64, crc, compSize, uncompSize) {
  for (const [z64, hasSig] of [[isZip64, true], [isZip64, false], [!isZip64, true], [!isZip64, false]]) {
    const len = (hasSig ? 4 : 0) + 4 + (z64 ? 16 : 8)
    const look = await reader.peek(len + 4)
    if (look === null) continue
    const view = new DataView(look.buffer, look.byteOffset, len + 4)
    if (hasSig && view.getUint32(0, true) !== DD_SIG) continue
    if (!isNextHeaderSig(view.getUint32(len, true))) continue
    const dd = decodeDataDescriptor(look.subarray(0, len), { zip64: z64, hasSignature: hasSig })
    if ((crc >>> 0) === (dd.crc32 >>> 0) && compSize === dd.compressedSize && uncompSize === dd.uncompressedSize) {
      await reader.skip(len)
      return
    }
  }
  verifyEntryIntegrity(crc, compSize, uncompSize, await readDataDescriptor(reader, isZip64))
}

export async function * streamKnownStored (reader, size, expectedCrc) {
  const total = BigInt(size)
  let remaining = total
  let crc = 0
  while (remaining > 0n) {
    const cap = remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(remaining)
    const chunk = await reader.readExact(reader.bufferedLength > 0 ? Math.min(cap, reader.bufferedLength) : cap)
    remaining -= BigInt(chunk.byteLength)
    crc = computeCrc32(chunk, crc) >>> 0
    yield chunk
  }
  verifyEntryIntegrity(crc, total, total, { crc32: expectedCrc, compressedSize: total, uncompressedSize: total })
}

export async function * streamKnownDeflated (reader, compressedSize, uncompressedSize, expectedCrc) {
  const { inflate, queue } = createInflateQueue()
  const pump = (async () => {
    let remaining = BigInt(compressedSize)
    try {
      while (remaining > 0n) {
        const cap = remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(remaining)
        const chunk = await reader.readExact(reader.bufferedLength > 0 ? Math.min(cap, reader.bufferedLength) : cap)
        remaining -= BigInt(chunk.byteLength)
        if (!inflate.write(chunk) && !inflate.destroyed) {
          await new Promise((resolve, reject) => {
            inflate.once('drain', resolve)
            inflate.once('close', resolve)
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
    crc32: expectedCrc, compressedSize: BigInt(compressedSize), uncompressedSize: BigInt(uncompressedSize)
  })
}

export async function * streamBit3Deflated (reader, isZip64) {
  const { inflate, queue } = createInflateQueue()
  const pump = (async () => {
    try {
      while (!queue.closed) {
        const head = await reader.peekChunk()
        if (head === null) throw new ArchiveError('Unexpected EOF in Bit-3 deflate stream', ERR_CORRUPT_ARCHIVE)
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
  await verifyBit3DeflateDescriptor(reader, isZip64, crc, BigInt(inflate.bytesWritten), uncompressedSize)
}

export async function * streamBit3Stored (reader, isZip64) {
  const noSigLen = isZip64 ? 20 : 12
  const sigLen = noSigLen + 4
  let crc = 0
  let total = 0n
  let searchFrom = noSigLen

  while (true) {
    const m = await reader.indexOfSignature(PK_MAGIC, { startOffset: searchFrom, maxBytes: CHUNK_LIMIT })
    if (m === -1) {
      if (reader.bufferedLength > sigLen + 3) {
        const safe = await reader.readExact(reader.bufferedLength - (sigLen + 3))
        crc = computeCrc32(safe, crc) >>> 0
        total += BigInt(safe.byteLength)
        searchFrom = noSigLen
        yield safe
        continue
      }
      throw new ArchiveError('Unexpected EOF before stored Data Descriptor', ERR_CORRUPT_ARCHIVE)
    }

    const look = await reader.peek(m + 4)
    if (look === null) throw new ArchiveError('Unexpected EOF after stored entry', ERR_CORRUPT_ARCHIVE)
    if (!isNextHeaderSig(new DataView(look.buffer, look.byteOffset + m, 4).getUint32(0, true))) {
      searchFrom = m + 1
      continue
    }

    let cursor = m
    if (cursor >= sigLen) {
      if (cursor > sigLen) {
        const pre = await reader.readExact(cursor - sigLen)
        crc = computeCrc32(pre, crc) >>> 0
        total += BigInt(pre.byteLength)
        cursor = sigLen
        yield pre
      }
      const cand = await reader.peek(sigLen)
      if (new DataView(cand.buffer, cand.byteOffset, 4).getUint32(0, true) === DD_SIG) {
        const dd = decodeDataDescriptor(cand, { zip64: isZip64, hasSignature: true })
        if ((crc >>> 0) === (dd.crc32 >>> 0) && total === dd.compressedSize && total === dd.uncompressedSize) {
          await reader.skip(sigLen)
          return
        }
      }
    }

    if (cursor > noSigLen) {
      const step = await reader.readExact(cursor - noSigLen)
      crc = computeCrc32(step, crc) >>> 0
      total += BigInt(step.byteLength)
      cursor = noSigLen
      yield step
    }
    const ddNoSig = decodeDataDescriptor(await reader.peek(noSigLen), { zip64: isZip64, hasSignature: false })
    if ((crc >>> 0) === (ddNoSig.crc32 >>> 0) && total === ddNoSig.compressedSize && total === ddNoSig.uncompressedSize) {
      await reader.skip(noSigLen)
      return
    }
    searchFrom = cursor + 1
  }
}
