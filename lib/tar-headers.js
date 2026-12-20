import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'

export const TAR_BLOCK_SIZE = 512
export const TYPE_FILE = '0'
export const TYPE_HARDLINK = '1'
export const TYPE_SYMLINK = '2'
export const TYPE_DIRECTORY = '5'
export const TYPE_PAX = 'x'
export const TYPE_PAX_GLOBAL = 'g'
export const TYPE_GNU_LONGNAME = 'L'
export const TYPE_GNU_LONGLINK = 'K'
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

function toAsciiSlice (str, maxLen) {
  let out = ''
  for (let i = 0; i < str.length && out.length < maxLen; i++) {
    const code = str.charCodeAt(i)
    out += code >= 0x20 && code <= 0x7e ? str[i] : '_'
  }
  return encoder.encode(out)
}

function splitUstarPath (p) {
  const bytes = encoder.encode(p)
  if (bytes.byteLength <= 100) return { prefix: new Uint8Array(0), name: bytes }
  const slash = p.lastIndexOf('/', 155)
  if (slash > 0) {
    const pre = encoder.encode(p.slice(0, slash))
    const rest = encoder.encode(p.slice(slash + 1))
    if (pre.byteLength <= 155 && rest.byteLength <= 100) {
      return { prefix: pre, name: rest }
    }
  }
  return { prefix: new Uint8Array(0), name: toAsciiSlice(p, 99) }
}

export function encodeUstarHeader (opts) {
  const {
    path,
    mode = 0o644,
    uid = 0,
    gid = 0,
    size = 0n,
    mtime = new Date(),
    typeflag = TYPE_FILE,
    linkname = '',
    uname = '',
    gname = ''
  } = opts
  const block = new Uint8Array(TAR_BLOCK_SIZE)
  const { prefix, name } = splitUstarPath(path)
  block.set(name, 0)
  block.set(encodeTarNumber(mode & 0o7777, 8), 100)
  block.set(encodeTarNumber(uid, 8), 108)
  block.set(encodeTarNumber(gid, 8), 116)
  block.set(encodeTarNumber(size, 12), 124)
  const sec = BigInt(Math.max(0, Math.floor(mtime.getTime() / 1000)))
  block.set(encodeTarNumber(sec, 12), 136)
  block[156] = typeflag.charCodeAt(0)
  block.set(toAsciiSlice(linkname, 100), 157)
  block.set(encoder.encode('ustar\0'), 257)
  block.set(encoder.encode('00'), 263)
  block.set(toAsciiSlice(uname, 31), 265)
  block.set(toAsciiSlice(gname, 31), 297)
  block.set(prefix, 345)

  const sum = computeUstarChecksum(block)
  const chkStr = `${sum.toString(8).padStart(6, '0')}\0 `
  block.set(encoder.encode(chkStr), 148)
  return block
}

export function decodeUstarHeader (block) {
  if (!(block instanceof Uint8Array) || block.byteLength !== TAR_BLOCK_SIZE) {
    throw new ArchiveError('TAR header block must be exactly 512 bytes', ERR_CORRUPT_ARCHIVE)
  }
  const chkRaw = readNullTerminated(block.subarray(148, 156)).trim()
  if (chkRaw.length === 0 || !/^[0-7]+$/.test(chkRaw)) {
    throw new ArchiveError('Invalid TAR header checksum field', ERR_CORRUPT_ARCHIVE)
  }
  const storedSum = Number.parseInt(chkRaw, 8)
  if (storedSum !== computeUstarChecksum(block)) {
    throw new ArchiveError('TAR header checksum mismatch', ERR_CORRUPT_ARCHIVE)
  }

  const name = readNullTerminated(block.subarray(0, 100))
  const prefix = readNullTerminated(block.subarray(345, 500))
  const path = prefix.length > 0 ? `${prefix}/${name}` : name
  const mode = Number(decodeTarNumber(block.subarray(100, 108))) & 0o7777
  const size = decodeTarNumber(block.subarray(124, 136))
  const mtimeSec = Number(decodeTarNumber(block.subarray(136, 148)))
  const typeflag = block[156] === 0 ? TYPE_FILE : String.fromCharCode(block[156])
  const linkname = readNullTerminated(block.subarray(157, 257))
  return { path, mode, size, mtime: new Date(mtimeSec * 1000), typeflag, linkname }
}

function hasNonAscii (str) {
  for (let i = 0; i < str.length; i++) {
    const code = str.charCodeAt(i)
    if (code < 0x20 || code > 0x7e) return true
  }
  return false
}

export function buildPaxFields ({ path, linkname = '', size = 0n, mtime = new Date() }) {
  const fields = {}
  if (hasNonAscii(path) || encoder.encode(path).byteLength > 100) fields.path = path
  if (linkname && (hasNonAscii(linkname) || encoder.encode(linkname).byteLength > 100)) fields.linkpath = linkname
  if (BigInt(size) > MAX_OCTAL_SIZE) fields.size = BigInt(size).toString()
  const ms = mtime.getTime()
  if (ms < 0 || ms % 1000 !== 0) fields.mtime = (ms / 1000).toString()
  return Object.keys(fields).length > 0 ? fields : null
}

export function encodePaxRecords (records) {
  const chunks = []
  let total = 0
  for (const [key, value] of Object.entries(records)) {
    if (value === undefined || value === null) continue
    const suffix = encoder.encode(` ${key}=${value}\n`)
    let len = suffix.byteLength + 1
    while (String(len).length + suffix.byteLength !== len) {
      len = String(len).length + suffix.byteLength
    }
    const prefix = encoder.encode(String(len))
    chunks.push(prefix, suffix)
    total += prefix.byteLength + suffix.byteLength
  }
  const out = new Uint8Array(total)
  let offset = 0
  for (const c of chunks) {
    out.set(c, offset)
    offset += c.byteLength
  }
  return out
}

export function decodePaxRecords (bytes) {
  const out = Object.create(null)
  let pos = 0
  while (pos < bytes.byteLength && bytes[pos] !== 0) {
    const space = bytes.indexOf(0x20, pos)
    if (space === -1) throw new ArchiveError('Malformed PAX record: missing length delimiter', ERR_CORRUPT_ARCHIVE)
    const lenStr = decoder.decode(bytes.subarray(pos, space))
    if (!/^[0-9]+$/.test(lenStr)) throw new ArchiveError('Malformed PAX record length', ERR_CORRUPT_ARCHIVE)
    const recLen = Number(lenStr)
    if (recLen < 5 || pos + recLen > bytes.byteLength || bytes[pos + recLen - 1] !== 0x0a) {
      throw new ArchiveError('Malformed PAX record bounds or newline', ERR_CORRUPT_ARCHIVE)
    }
    const body = decoder.decode(bytes.subarray(space + 1, pos + recLen - 1))
    const eq = body.indexOf('=')
    if (eq <= 0) throw new ArchiveError('Malformed PAX record key=value', ERR_CORRUPT_ARCHIVE)
    out[body.slice(0, eq)] = body.slice(eq + 1)
    pos += recLen
  }
  return out
}
