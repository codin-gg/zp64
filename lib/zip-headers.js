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
