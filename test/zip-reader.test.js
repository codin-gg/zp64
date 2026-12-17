import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { deflateRawSync, crc32 } from 'node:zlib'
import {
  createZipWriter,
  readZipEntries,
  ArchiveError,
  ERR_CORRUPT_ARCHIVE,
  ERR_PATH_TRAVERSAL,
  ERR_UNSUPPORTED_METHOD
} from '../index.js'
import {
  FLAG_ENCRYPTED,
  FLAG_UTF8,
  METHOD_STORE,
  METHOD_DEFLATE,
  encodeLocalFileHeader,
  encodeZip64Footer
} from '../lib/zip-headers.js'

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('ZipReader edge cases & framing', () => {
  it('handles unconsumed entries, early break mid-entry, and literal DD_SIG bytes inside stored payloads', async () => {
    const writer = createZipWriter()
    const out = collect(writer)

    // Stored payload containing literal 0x08074b50 (50 4b 07 08) signature bytes!
    const trickyStored = Buffer.from([
      0x10, 0x20, 0x50, 0x4b, 0x07, 0x08, 0x99, 0x88,
      0x50, 0x4b, 0x07, 0x08, 0x00, 0x01, 0x02, 0x03
    ])
    await writer.add('skip-me.txt', 'ignored-content-'.repeat(200))
    await writer.add('partial.bin', Readable.from([Buffer.alloc(20_000, 0x31), Buffer.alloc(20_000, 0x32)]))
    await writer.add('tricky.raw', trickyStored, { store: true })
    await writer.finalize()
    const archive = await out

    const seen = []
    for await (const entry of readZipEntries(Readable.from([archive]))) {
      if (entry.path === 'skip-me.txt') {
        // intentionally do not iterate entry
        assert.equal(entry.consumed, false)
        assert.equal(entry.mode, 0o644)
        assert.ok(entry.mtime instanceof Date)
        continue
      }
      if (entry.path === 'partial.bin') {
        let chunksRead = 0
        for await (const chunk of entry) {
          assert.equal(chunk[0], 0x31)
          if (++chunksRead === 1) break // break early mid-stream!
        }
        await assert.rejects(async () => {
          for await (const _ of entry) { /* second iteration forbidden */ }
        }, /already been iterated/)
        continue
      }
      const data = await collect(entry)
      assert.equal(entry.consumed, true)
      seen.push({ path: entry.path, data })
    }

    assert.equal(seen.length, 1)
    assert.equal(seen[0].path, 'tricky.raw')
    assert.deepEqual(seen[0].data, trickyStored)
  })

  it('reads upfront-sized stored and deflated entries without Data Descriptors', async () => {
    const enc = new TextEncoder()
    const body1 = enc.encode('upfront-stored')
    const lfh1 = encodeLocalFileHeader({
      nameBytes: enc.encode('s.txt'),
      extraBytes: new Uint8Array(0),
      flags: FLAG_UTF8,
      method: METHOD_STORE,
      dosTime: 0,
      dosDate: 0x21,
      crc32: crc32(body1),
      compressedSize: body1.byteLength,
      uncompressedSize: body1.byteLength,
      versionNeeded: 20
    })

    const raw2 = enc.encode('upfront-deflated-payload-'.repeat(20))
    const comp2 = deflateRawSync(raw2)
    const lfh2 = encodeLocalFileHeader({
      nameBytes: enc.encode('d.txt'),
      extraBytes: new Uint8Array(0),
      flags: FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0,
      dosDate: 0x21,
      crc32: crc32(raw2),
      compressedSize: comp2.byteLength,
      uncompressedSize: raw2.byteLength,
      versionNeeded: 20
    })

    const footer = encodeZip64Footer({ entryCount: 2n, cdSize: 0n, cdOffset: 0n })
    const full = Buffer.concat([lfh1, body1, lfh2, comp2, footer])

    const results = []
    for await (const entry of readZipEntries(Readable.from([full]))) {
      results.push({ path: entry.path, text: (await collect(entry)).toString() })
    }
    assert.deepEqual(results, [
      { path: 's.txt', text: 'upfront-stored' },
      { path: 'd.txt', text: Buffer.from(raw2).toString() }
    ])
  })

  it('rejects corrupt signatures, CRC mismatches, encrypted entries, unsupported methods, and Zip-Slip LFHs', async () => {
    // 1) Invalid signature
    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([Buffer.from('NOT_A_ZIP')]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // 2) Encrypted flag
    const encLfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('sec.txt'),
      extraBytes: new Uint8Array(0),
      flags: FLAG_ENCRYPTED,
      method: METHOD_STORE,
      dosTime: 0,
      dosDate: 0
    })
    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([encLfh]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_UNSUPPORTED_METHOD)

    // 3) Unsupported compression method (12 = BZIP2)
    const bzLfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('bz.txt'),
      extraBytes: new Uint8Array(0),
      flags: 0,
      method: 12,
      dosTime: 0,
      dosDate: 0
    })
    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([bzLfh]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_UNSUPPORTED_METHOD)

    // 4) Malicious Zip-Slip LFH filename
    const slipLfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('../etc/passwd'),
      extraBytes: new Uint8Array(0),
      flags: 0,
      method: METHOD_STORE,
      dosTime: 0,
      dosDate: 0,
      compressedSize: 0,
      uncompressedSize: 0
    })
    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([slipLfh]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL)

    // 5) CRC32 mismatch on Bit-3 stored entry
    const writer = createZipWriter()
    const out = collect(writer)
    await writer.add('corrupt.bin', Buffer.from('hello-crc-check'), { store: true })
    await writer.finalize()
    const corruptBuf = Buffer.from(await out)
    const idx = corruptBuf.indexOf('hello-crc-check')
    corruptBuf[idx] ^= 0xff

    await assert.rejects(async () => {
      for await (const entry of readZipEntries(Readable.from([corruptBuf]))) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)
  })
})
