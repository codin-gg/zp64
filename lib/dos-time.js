export const EXT_TIMESTAMP_ID = 0x5455

const S_IFREG = 0o100000
const S_IFDIR = 0o040000
const DOS_ATTR_DIR = 0x10

export function dateToDos (date = new Date()) {
  const d = date instanceof Date && !Number.isNaN(date.getTime()) ? date : new Date()
  const year = d.getUTCFullYear()
  if (year < 1980) {
    return { dosTime: 0, dosDate: (1 << 5) | 1 }
  }
  if (year > 2107) {
    return {
      dosTime: (23 << 11) | (59 << 5) | 29,
      dosDate: (127 << 9) | (12 << 5) | 31
    }
  }

  const dosTime =
    ((d.getUTCHours() & 0x1f) << 11) |
    ((d.getUTCMinutes() & 0x3f) << 5) |
    ((d.getUTCSeconds() >> 1) & 0x1f)

  const dosDate =
    (((year - 1980) & 0x7f) << 9) |
    (((d.getUTCMonth() + 1) & 0x0f) << 5) |
    (d.getUTCDate() & 0x1f)

  return { dosTime, dosDate }
}

export function dosToDate (dosTime, dosDate) {
  const year = ((dosDate >> 9) & 0x7f) + 1980
  const month = Math.max(1, (dosDate >> 5) & 0x0f) - 1
  const day = Math.max(1, dosDate & 0x1f)
  const hours = (dosTime >> 11) & 0x1f
  const minutes = (dosTime >> 5) & 0x3f
  const seconds = (dosTime & 0x1f) * 2
  return new Date(Date.UTC(year, month, day, hours, minutes, seconds))
}

export function modeToExternalAttributes (mode, { isDirectory = false } = {}) {
  const fallback = isDirectory ? 0o755 : 0o644
  const perms = (mode ?? fallback) & 0o7777
  const unixMode = (isDirectory ? S_IFDIR : S_IFREG) | perms
  const dosAttr = isDirectory ? DOS_ATTR_DIR : 0
  return (((unixMode << 16) >>> 0) | dosAttr) >>> 0
}

export function externalAttributesToMode (externalAttributes, { isDirectory = false } = {}) {
  const unixMode = (externalAttributes >>> 16) & 0xffff
  if (unixMode === 0) return isDirectory ? 0o755 : 0o644
  return unixMode & 0o7777
}

export function encodeExtendedTimestamp (date = new Date()) {
  const d = date instanceof Date && !Number.isNaN(date.getTime()) ? date : new Date()
  const out = new Uint8Array(9)
  const view = new DataView(out.buffer)
  view.setUint16(0, EXT_TIMESTAMP_ID, true)
  view.setUint16(2, 5, true)
  out[4] = 0x01
  view.setInt32(5, Math.floor(d.getTime() / 1000), true)
  return out
}

export function decodeExtendedTimestamp (extraBytes) {
  if (!(extraBytes instanceof Uint8Array) || extraBytes.byteLength < 9) return null
  const view = new DataView(extraBytes.buffer, extraBytes.byteOffset, extraBytes.byteLength)
  let offset = 0
  while (offset + 4 <= extraBytes.byteLength) {
    const id = view.getUint16(offset, true)
    const size = view.getUint16(offset + 2, true)
    if (offset + 4 + size > extraBytes.byteLength) break
    if (id === EXT_TIMESTAMP_ID && size >= 5) {
      const flags = extraBytes[offset + 4]
      if ((flags & 0x01) !== 0) {
        const seconds = view.getInt32(offset + 5, true)
        return new Date(seconds * 1000)
      }
    }
    offset += 4 + size
  }
  return null
}
