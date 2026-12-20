import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'

export const LFH_SIG = 0x04034b50
export const DD_SIG = 0x08074b50
export const CDH_SIG = 0x02014b50
export const ZIP64_EOCD_SIG = 0x06064b50
export const ZIP64_LOCATOR_SIG = 0x07064b50
export const EOCD_SIG = 0x06054b50

export const ZIP64_EXTRA_ID = 0x0001
export const VERSION_ZIP64 = 45
export const VERSION_MADE_BY_UNIX = (3 << 8) | VERSION_ZIP64

export const FLAG_ENCRYPTED = 0x0001
export const FLAG_DATA_DESCRIPTOR = 0x0008
export const FLAG_UTF8 = 0x0800

export const METHOD_STORE = 0
export const METHOD_DEFLATE = 8

export const UINT16_MAX = 0xffff
export const UINT32_MAX = 0xffffffff

function clampUint32 (value) {
  const big = BigInt(value)
  return big >= 0xffffffffn ? UINT32_MAX : Number(big)
}

export function concatBytes (arrays) {
  let total = 0
  for (const a of arrays) total += a.byteLength
  const out = new Uint8Array(total)
  let offset = 0
  for (const a of arrays) {
    out.set(a, offset)
    offset += a.byteLength
  }
  return out
}

export function encodeZip64Extra ({ uncompressedSize = 0n, compressedSize = 0n, offset = null } = {}) {
  const hasOffset = offset !== null
  const dataLen = hasOffset ? 24 : 16
  const out = new Uint8Array(4 + dataLen)
  const view = new DataView(out.buffer)
  view.setUint16(0, ZIP64_EXTRA_ID, true)
  view.setUint16(2, dataLen, true)
  view.setBigUint64(4, BigInt(uncompressedSize), true)
  view.setBigUint64(12, BigInt(compressedSize), true)
  if (hasOffset) {
    view.setBigUint64(20, BigInt(offset), true)
  }
  return out
}

export function decodeZip64Extra (extraBytes, { needUncompressed = false, needCompressed = false, needOffset = false } = {}) {
  if (!(extraBytes instanceof Uint8Array) || extraBytes.byteLength < 4) {
    return { hasZip64: false, uncompressedSize: null, compressedSize: null, offset: null }
  }
  const view = new DataView(extraBytes.buffer, extraBytes.byteOffset, extraBytes.byteLength)
  let pos = 0
  while (pos + 4 <= extraBytes.byteLength) {
    const id = view.getUint16(pos, true)
    const size = view.getUint16(pos + 2, true)
    if (pos + 4 + size > extraBytes.byteLength) {
      throw new ArchiveError('Truncated ZIP extra field block', ERR_CORRUPT_ARCHIVE)
    }
    if (id === ZIP64_EXTRA_ID) {
      let cursor = pos + 4
      const end = cursor + size
      if (!needOffset && size === 16) {
        return {
          hasZip64: true,
          uncompressedSize: needUncompressed ? view.getBigUint64(cursor, true) : null,
          compressedSize: needCompressed ? view.getBigUint64(cursor + 8, true) : null,
          offset: null
        }
      }
      let uncompressedSize = null
      let compressedSize = null
      let offset = null
      if (needUncompressed && cursor + 8 <= end) {
        uncompressedSize = view.getBigUint64(cursor, true)
        cursor += 8
      }
      if (needCompressed && cursor + 8 <= end) {
        compressedSize = view.getBigUint64(cursor, true)
        cursor += 8
      }
      if (needOffset && cursor + 8 <= end) {
        offset = view.getBigUint64(cursor, true)
      }
      return { hasZip64: true, uncompressedSize, compressedSize, offset }
    }
    pos += 4 + size
  }
  return { hasZip64: false, uncompressedSize: null, compressedSize: null, offset: null }
}

export function encodeLocalFileHeader (opts) {
  const { nameBytes, extraBytes, flags, method, dosTime, dosDate, crc32 = 0, compressedSize = UINT32_MAX, uncompressedSize = UINT32_MAX, versionNeeded = VERSION_ZIP64 } = opts
  const out = new Uint8Array(30 + nameBytes.byteLength + extraBytes.byteLength)
  const view = new DataView(out.buffer)
  view.setUint32(0, LFH_SIG, true)
  view.setUint16(4, versionNeeded, true)
  view.setUint16(6, flags, true)
  view.setUint16(8, method, true)
  view.setUint16(10, dosTime, true)
  view.setUint16(12, dosDate, true)
  view.setUint32(14, crc32 >>> 0, true)
  view.setUint32(18, clampUint32(compressedSize), true)
  view.setUint32(22, clampUint32(uncompressedSize), true)
  view.setUint16(26, nameBytes.byteLength, true)
  view.setUint16(28, extraBytes.byteLength, true)
  out.set(nameBytes, 30)
  out.set(extraBytes, 30 + nameBytes.byteLength)
  return out
}

export function decodeLocalFileHeader (bytes) {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength < 30) {
    throw new ArchiveError('Truncated Local File Header', ERR_CORRUPT_ARCHIVE)
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  if (view.getUint32(0, true) !== LFH_SIG) {
    throw new ArchiveError('Invalid Local File Header signature', ERR_CORRUPT_ARCHIVE)
  }
  return {
    versionNeeded: view.getUint16(4, true),
    flags: view.getUint16(6, true),
    method: view.getUint16(8, true),
    dosTime: view.getUint16(10, true),
    dosDate: view.getUint16(12, true),
    crc32: view.getUint32(14, true),
    compressedSize: view.getUint32(18, true),
    uncompressedSize: view.getUint32(22, true),
    fileNameLength: view.getUint16(26, true),
    extraLength: view.getUint16(28, true)
  }
}

export function encodeZip64DataDescriptor ({ crc32, compressedSize, uncompressedSize }) {
  const out = new Uint8Array(24)
  const view = new DataView(out.buffer)
  view.setUint32(0, DD_SIG, true)
  view.setUint32(4, crc32 >>> 0, true)
  view.setBigUint64(8, BigInt(compressedSize), true)
  view.setBigUint64(16, BigInt(uncompressedSize), true)
  return out
}

export function decodeDataDescriptor (bytes, { zip64 = true, hasSignature = true } = {}) {
  const expected = (hasSignature ? 4 : 0) + 4 + (zip64 ? 16 : 8)
  if (!(bytes instanceof Uint8Array) || bytes.byteLength < expected) {
    throw new ArchiveError('Truncated Data Descriptor', ERR_CORRUPT_ARCHIVE)
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  let offset = 0
  if (hasSignature) {
    if (view.getUint32(0, true) !== DD_SIG) {
      throw new ArchiveError('Invalid Data Descriptor signature', ERR_CORRUPT_ARCHIVE)
    }
    offset = 4
  }
  const crc32 = view.getUint32(offset, true)
  offset += 4
  const compressedSize = zip64 ? view.getBigUint64(offset, true) : BigInt(view.getUint32(offset, true))
  offset += zip64 ? 8 : 4
  const uncompressedSize = zip64 ? view.getBigUint64(offset, true) : BigInt(view.getUint32(offset, true))
  return { crc32, compressedSize, uncompressedSize }
}

export function encodeCentralDirectoryHeader (opts) {
  const { nameBytes, extraBytes, commentBytes, flags, method, dosTime, dosDate, crc32, externalAttributes } = opts
  const out = new Uint8Array(46 + nameBytes.byteLength + extraBytes.byteLength + commentBytes.byteLength)
  const view = new DataView(out.buffer)
  view.setUint32(0, CDH_SIG, true)
  view.setUint16(4, VERSION_MADE_BY_UNIX, true)
  view.setUint16(6, VERSION_ZIP64, true)
  view.setUint16(8, flags, true)
  view.setUint16(10, method, true)
  view.setUint16(12, dosTime, true)
  view.setUint16(14, dosDate, true)
  view.setUint32(16, crc32 >>> 0, true)
  view.setUint32(20, UINT32_MAX, true)
  view.setUint32(24, UINT32_MAX, true)
  view.setUint16(28, nameBytes.byteLength, true)
  view.setUint16(30, extraBytes.byteLength, true)
  view.setUint16(32, commentBytes.byteLength, true)
  view.setUint32(38, externalAttributes >>> 0, true)
  view.setUint32(42, UINT32_MAX, true)
  out.set(nameBytes, 46)
  out.set(extraBytes, 46 + nameBytes.byteLength)
  out.set(commentBytes, 46 + nameBytes.byteLength + extraBytes.byteLength)
  return out
}

export function encodeZip64Footer ({ entryCount, cdSize, cdOffset, commentBytes = new Uint8Array(0) }) {
  const count = BigInt(entryCount)
  const size = BigInt(cdSize)
  const offset = BigInt(cdOffset)
  const eocd64Offset = offset + size
  const out = new Uint8Array(56 + 20 + 22 + commentBytes.byteLength)
  const view = new DataView(out.buffer)
  view.setUint32(0, ZIP64_EOCD_SIG, true)
  view.setBigUint64(4, 44n, true)
  view.setUint16(12, VERSION_MADE_BY_UNIX, true)
  view.setUint16(14, VERSION_ZIP64, true)
  view.setBigUint64(24, count, true)
  view.setBigUint64(32, count, true)
  view.setBigUint64(40, size, true)
  view.setBigUint64(48, offset, true)
  view.setUint32(56, ZIP64_LOCATOR_SIG, true)
  view.setBigUint64(64, eocd64Offset, true)
  view.setUint32(72, 1, true)
  view.setUint32(76, EOCD_SIG, true)
  view.setUint16(84, UINT16_MAX, true)
  view.setUint16(86, UINT16_MAX, true)
  view.setUint32(88, UINT32_MAX, true)
  view.setUint32(92, UINT32_MAX, true)
  view.setUint16(96, commentBytes.byteLength, true)
  out.set(commentBytes, 98)
  return out
}
