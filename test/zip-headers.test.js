import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import {
  CDH_SIG,
  ZIP64_EOCD_SIG,
  ZIP64_LOCATOR_SIG,
  EOCD_SIG,
  FLAG_DATA_DESCRIPTOR,
  FLAG_UTF8,
  METHOD_DEFLATE,
  UINT32_MAX,
  concatBytes,
  encodeZip64Extra,
  decodeZip64Extra,
  encodeLocalFileHeader,
  decodeLocalFileHeader,
  encodeZip64DataDescriptor,
  decodeDataDescriptor,
  encodeCentralDirectoryHeader,
  encodeZip64Footer
} from '../lib/zip-headers.js'
import { ArchiveError, ERR_CORRUPT_ARCHIVE } from '../lib/errors.js'

describe('zip-headers binary codecs', () => {
  it('encodes and decodes ZIP64 extra fields, LFH, and 32/64-bit Data Descriptors', () => {
    const extra = encodeZip64Extra({ uncompressedSize: 9876543210n, compressedSize: 1234567890n, offset: 4096n })
    assert.equal(extra.byteLength, 28)
    const decoded = decodeZip64Extra(extra, { needUncompressed: true, needCompressed: true, needOffset: true })
    assert.deepEqual(decoded, {
      hasZip64: true,
      uncompressedSize: 9876543210n,
      compressedSize: 1234567890n,
      offset: 4096n
    })
    assert.deepEqual(decodeZip64Extra(new Uint8Array(0)), {
      hasZip64: false,
      uncompressedSize: null,
      compressedSize: null,
      offset: null
    })

    const prefix = new Uint8Array([0x99, 0x99, 0x02, 0x00, 1, 2])
    assert.equal(decodeZip64Extra(prefix).hasZip64, false)
    assert.equal(decodeZip64Extra(concatBytes([prefix, extra]), { needUncompressed: true }).uncompressedSize, 9876543210n)

    assert.throws(
      () => decodeZip64Extra(new Uint8Array([0x01, 0x00, 0x20, 0x00, 1, 2])),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )

    const nameBytes = new TextEncoder().encode('hello.txt')
    const lfhExtra = encodeZip64Extra()
    const lfhBytes = encodeLocalFileHeader({
      nameBytes,
      extraBytes: lfhExtra,
      flags: FLAG_DATA_DESCRIPTOR | FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0x1234,
      dosDate: 0x5678
    })
    const lfh = decodeLocalFileHeader(lfhBytes)
    assert.equal(lfh.method, METHOD_DEFLATE)
    assert.equal(lfh.compressedSize, UINT32_MAX)
    assert.equal(lfh.fileNameLength, nameBytes.byteLength)
    assert.equal(lfh.extraLength, lfhExtra.byteLength)

    assert.throws(() => decodeLocalFileHeader(new Uint8Array(10)), ArchiveError)
    assert.throws(() => decodeLocalFileHeader(new Uint8Array(30)), ArchiveError)

    const dd64 = encodeZip64DataDescriptor({ crc32: 0xdeadbeef, compressedSize: 500n, uncompressedSize: 1000n })
    assert.deepEqual(decodeDataDescriptor(dd64, { zip64: true, hasSignature: true }), {
      crc32: 0xdeadbeef,
      compressedSize: 500n,
      uncompressedSize: 1000n
    })
    assert.deepEqual(decodeDataDescriptor(dd64.subarray(4), { zip64: true, hasSignature: false }), {
      crc32: 0xdeadbeef,
      compressedSize: 500n,
      uncompressedSize: 1000n
    })

    const dd32 = new Uint8Array(12)
    const dd32View = new DataView(dd32.buffer)
    dd32View.setUint32(0, 0x12345678, true)
    dd32View.setUint32(4, 10, true)
    dd32View.setUint32(8, 20, true)
    assert.deepEqual(decodeDataDescriptor(dd32, { zip64: false, hasSignature: false }), {
      crc32: 0x12345678,
      compressedSize: 10n,
      uncompressedSize: 20n
    })

    assert.throws(() => decodeDataDescriptor(new Uint8Array(8)), ArchiveError)
    assert.throws(() => decodeDataDescriptor(new Uint8Array(24)), ArchiveError)
  })

  it('encodes Central Directory Headers and ZIP64 EOCD + Locator + classic EOCD footers', () => {
    const enc = new TextEncoder()
    const cdh = encodeCentralDirectoryHeader({
      nameBytes: enc.encode('a.txt'),
      extraBytes: encodeZip64Extra({ uncompressedSize: 5n, compressedSize: 5n, offset: 0n }),
      commentBytes: enc.encode('note'),
      flags: FLAG_UTF8,
      method: 0,
      dosTime: 0,
      dosDate: 0,
      crc32: 123,
      externalAttributes: 0o100644 << 16
    })
    const cdhView = new DataView(cdh.buffer)
    assert.equal(cdhView.getUint32(0, true), CDH_SIG)

    const footer = encodeZip64Footer({
      entryCount: 3n,
      cdSize: BigInt(cdh.byteLength),
      cdOffset: 1024n,
      commentBytes: enc.encode('zp64')
    })
    const fView = new DataView(footer.buffer)
    assert.equal(fView.getUint32(0, true), ZIP64_EOCD_SIG)
    assert.equal(fView.getUint32(56, true), ZIP64_LOCATOR_SIG)
    assert.equal(fView.getUint32(76, true), EOCD_SIG)
    assert.equal(footer.byteLength, 98 + 4)
  })

  it('clamps >4 GiB sizes to 0xFFFFFFFF without 32-bit truncation and decodes 16-byte LFH ZIP64 extra', () => {
    const lfh = encodeLocalFileHeader({
      nameBytes: new Uint8Array([0x61]),
      extraBytes: encodeZip64Extra({ uncompressedSize: 100n, compressedSize: 5_000_000_000n }),
      flags: FLAG_UTF8,
      method: 0,
      dosTime: 0,
      dosDate: 0,
      compressedSize: 5_000_000_000n,
      uncompressedSize: 5_000_000_000
    })
    const parsed = decodeLocalFileHeader(lfh)
    assert.equal(parsed.compressedSize, UINT32_MAX)
    assert.equal(parsed.uncompressedSize, UINT32_MAX)

    const extra = encodeZip64Extra({ uncompressedSize: 100n, compressedSize: 5_000_000_000n })
    const z64 = decodeZip64Extra(extra, { needUncompressed: false, needCompressed: true })
    assert.equal(z64.compressedSize, 5_000_000_000n)
  })
})
