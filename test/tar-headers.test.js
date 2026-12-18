import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import {
  TYPE_FILE,
  TYPE_SYMLINK,
  isZeroBlock,
  encodeTarNumber,
  decodeTarNumber,
  encodeUstarHeader,
  decodeUstarHeader,
  buildPaxFields,
  encodePaxRecords,
  decodePaxRecords
} from '../lib/tar-headers.js'
import { ArchiveError, ERR_CORRUPT_ARCHIVE } from '../lib/errors.js'

describe('tar-headers (ustar + PAX)', () => {
  it('encodes and decodes octal and base-256 numbers, zero blocks, and 512-byte ustar headers', () => {
    assert.equal(isZeroBlock(new Uint8Array(512)), true)
    assert.equal(isZeroBlock(new Uint8Array([0, 1])), false)

    const small = encodeTarNumber(0o755, 8)
    assert.equal(decodeTarNumber(small), 0o755n)

    // > 8 GiB triggers base-256 encoding
    const hugeVal = 20_000_000_000n
    const huge = encodeTarNumber(hugeVal, 12)
    assert.equal((huge[0] & 0x80) !== 0, true)
    assert.equal(decodeTarNumber(huge), hugeVal)

    assert.throws(() => encodeTarNumber(-1n, 8), RangeError)
    assert.throws(
      () => decodeTarNumber(new TextEncoder().encode('9999999\0')),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )

    // Prefix + name splitting for 101..255 ASCII paths
    const splitPath = `${'a'.repeat(80)}/${'b'.repeat(60)}.txt`
    const block = encodeUstarHeader({
      path: splitPath,
      mode: 0o755,
      size: 1024n,
      mtime: new Date('2026-12-20T10:00:00Z'),
      typeflag: TYPE_FILE
    })
    const parsed = decodeUstarHeader(block)
    assert.equal(parsed.path, splitPath)
    assert.equal(parsed.mode, 0o755)
    assert.equal(parsed.size, 1024n)
    assert.equal(parsed.mtime.toISOString(), '2026-12-20T10:00:00.000Z')

    // Checksum corruption detection
    const corrupted = new Uint8Array(block)
    corrupted[0] ^= 0xff
    assert.throws(() => decodeUstarHeader(corrupted), ArchiveError)
    assert.throws(() => decodeUstarHeader(new Uint8Array(10)), ArchiveError)
  })

  it('computes self-inclusive PAX record byte lengths across 9->10 and 99->100 boundaries', () => {
    // "9 a=1234\n" is 9 bytes; "10 a=12345\n" crosses 1->2 digit length prefix!
    const boundary = encodePaxRecords({ a: '12345', path: 'dir/🇲🇹-🚀/' + 'x'.repeat(90) })
    const decoded = decodePaxRecords(boundary)
    assert.equal(decoded.a, '12345')
    assert.equal(decoded.path, 'dir/🇲🇹-🚀/' + 'x'.repeat(90))

    assert.equal(buildPaxFields({ path: 'short.txt', size: 10n, mtime: new Date('2026-01-01T00:00:00Z') }), null)
    const paxNeeded = buildPaxFields({
      path: 'unicode-🚀.txt',
      linkname: '../' + 'long-'.repeat(25),
      size: 9_000_000_000n,
      mtime: new Date('2026-01-01T00:00:00.500Z')
    })
    assert.equal(paxNeeded.path, 'unicode-🚀.txt')
    assert.ok(paxNeeded.linkpath.startsWith('../long-'))
    assert.equal(paxNeeded.size, '9000000000')
    assert.ok(paxNeeded.mtime.endsWith('.5'))

    // Malformed PAX records
    const enc = new TextEncoder()
    assert.throws(() => decodePaxRecords(enc.encode('badrecord')), ArchiveError)
    assert.throws(() => decodePaxRecords(enc.encode('xx a=b\n')), ArchiveError)
    assert.throws(() => decodePaxRecords(enc.encode('99 a=b\n')), ArchiveError)
    assert.throws(() => decodePaxRecords(enc.encode('7 =val\n')), ArchiveError)

    // Symlink header check
    const sym = encodeUstarHeader({ path: 'bin/cur', typeflag: TYPE_SYMLINK, linkname: '../target' })
    assert.equal(decodeUstarHeader(sym).typeflag, TYPE_SYMLINK)
  })
})
