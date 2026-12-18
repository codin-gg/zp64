import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'

export const TAR_BLOCK_SIZE = 512
export const TYPE_FILE = '0'
export const TYPE_SYMLINK = '2'
export const TYPE_DIRECTORY = '5'
export const TYPE_PAX = 'x'
export const TYPE_PAX_GLOBAL = 'g'
export const MAX_OCTAL_SIZE = 0o77777777777n

const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: false })

export function isZeroBlock (block) {
  for (let i = 0; i < block.byteLength; i++) {
    if (block[i] !== 0) return false
  }
  return true
}

export function encodeTarNumber (value, width) {
  const big = BigInt(value)
  if (big < 0n) {
    throw new RangeError('TAR numeric header field cannot be negative')
  }
  const maxOctal = (1n << BigInt((width - 1) * 3)) - 1n
  const out = new Uint8Array(width)
  if (big <= maxOctal) {
    const oct = big.toString(8).padStart(width - 1, '0')
    out.set(encoder.encode(oct), 0)
    out[width - 1] = 0
    return out
  }
  let rem = big
  for (let i = width - 1; i >= 1; i--) {
    out[i] = Number(rem & 0xffn)
    rem >>= 8n
  }
  out[0] = 0x80 | Number(rem & 0x7fn)
  return out
}

export function decodeTarNumber (bytes) {
  if ((bytes[0] & 0x80) !== 0) {
    let val = BigInt(bytes[0] & 0x7f)
    for (let i = 1; i < bytes.byteLength; i++) {
      val = (val << 8n) | BigInt(bytes[i])
    }
    return val
  }
  const text = readNullTerminated(bytes).trim()
  if (text.length === 0) return 0n
  if (!/^[0-7]+$/.test(text)) {
    throw new ArchiveError(`Invalid octal field in TAR header: ${text}`, ERR_CORRUPT_ARCHIVE)
  }
  return BigInt(`0o${text}`)
}

export function readNullTerminated (bytes) {
  let end = bytes.indexOf(0)
  if (end === -1) end = bytes.byteLength
  return decoder.decode(bytes.subarray(0, end))
}

export function computeUstarChecksum (block) {
  let sum = 8 * 0x20
  for (let i = 0; i < 148; i++) sum += block[i]
  for (let i = 156; i < 512; i++) sum += block[i]
  return sum
}
