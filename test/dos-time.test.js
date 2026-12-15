import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import {
  dateToDos,
  dosToDate,
  modeToExternalAttributes,
  externalAttributesToMode,
  encodeExtendedTimestamp,
  decodeExtendedTimestamp
} from '../lib/dos-time.js'

describe('dos-time helpers', () => {
  it('round-trips MS-DOS dates within 2-second granularity and clamps out-of-range years', () => {
    const sample = new Date('2026-12-20T21:30:44Z')
    const { dosTime, dosDate } = dateToDos(sample)
    assert.equal(dosToDate(dosTime, dosDate).toISOString(), '2026-12-20T21:30:44.000Z')

    const preEpoch = dateToDos(new Date('1970-01-01T00:00:00Z'))
    assert.equal(dosToDate(preEpoch.dosTime, preEpoch.dosDate).toISOString(), '1980-01-01T00:00:00.000Z')

    const farFuture = dateToDos(new Date('2150-06-15T12:00:00Z'))
    assert.equal(dosToDate(farFuture.dosTime, farFuture.dosDate).toISOString(), '2107-12-31T23:59:58.000Z')

    const fallback = dateToDos(new Date('invalid'))
    assert.ok(dosToDate(fallback.dosTime, fallback.dosDate) instanceof Date)
  })

  it('encodes and decodes Unix external file attributes for files and directories', () => {
    const fileAttr = modeToExternalAttributes(0o755, { isDirectory: false })
    assert.equal(fileAttr >>> 16, 0o100755)
    assert.equal(externalAttributesToMode(fileAttr), 0o755)

    const dirAttr = modeToExternalAttributes(undefined, { isDirectory: true })
    assert.equal(dirAttr & 0xff, 0x10)
    assert.equal(externalAttributesToMode(dirAttr, { isDirectory: true }), 0o755)

    assert.equal(externalAttributesToMode(0, { isDirectory: false }), 0o644)
    assert.equal(externalAttributesToMode(0, { isDirectory: true }), 0o755)
  })

  it('encodes and decodes 0x5455 Extended Timestamp extra fields', () => {
    const target = new Date('2026-12-20T21:29:31Z')
    const extra = encodeExtendedTimestamp(target)
    assert.equal(extra.byteLength, 9)
    assert.equal(decodeExtendedTimestamp(extra).toISOString(), '2026-12-20T21:29:31.000Z')

    // Preceded by another extra block and followed by truncated garbage
    const prefix = new Uint8Array([0x99, 0x99, 0x02, 0x00, 0xaa, 0xbb])
    const combined = new Uint8Array(prefix.length + extra.length)
    combined.set(prefix, 0)
    combined.set(extra, prefix.length)
    assert.equal(decodeExtendedTimestamp(combined).toISOString(), '2026-12-20T21:29:31.000Z')

    assert.equal(decodeExtendedTimestamp(new Uint8Array(4)), null)
    assert.equal(decodeExtendedTimestamp(new Uint8Array([0x55, 0x54, 0x10, 0x00, 0x01, 0, 0, 0, 0])), null)
    assert.equal(decodeExtendedTimestamp(new Uint8Array([0x55, 0x54, 0x05, 0x00, 0x00, 0, 0, 0, 0])), null)
  })
})
