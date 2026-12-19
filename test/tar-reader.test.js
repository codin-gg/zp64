import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import {
  readTarEntries,
  readTarGzEntries,
  ArchiveError,
  ERR_CORRUPT_ARCHIVE,
  ERR_PATH_TRAVERSAL
} from '../index.js'
import {
  TYPE_FILE,
  TYPE_PAX,
  TYPE_PAX_GLOBAL,
  encodeUstarHeader,
  encodePaxRecords
} from '../lib/tar-headers.js'

function pad512 (bytes) {
  const rem = bytes.byteLength % 512
  if (rem === 0) return bytes
  const out = new Uint8Array(bytes.byteLength + (512 - rem))
  out.set(bytes, 0)
  return out
}

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('TarReader PAX overrides & error handling', () => {
  it('applies global and per-entry PAX overrides (path, size, mtime) and validates bad PAX fields', async () => {
    const enc = new TextEncoder()
    const gPax = encodePaxRecords({ mtime: '1700000000.5' })
    const gHdr = encodeUstarHeader({ path: 'PaxHeader/global', size: BigInt(gPax.byteLength), typeflag: TYPE_PAX_GLOBAL })

    const body = enc.encode('hello-pax-override')
    const xPax = encodePaxRecords({ path: 'override/🚀.txt', size: String(body.byteLength) })
    const xHdr = encodeUstarHeader({ path: 'PaxHeader/x', size: BigInt(xPax.byteLength), typeflag: TYPE_PAX })
    const fHdr = encodeUstarHeader({ path: 'ignored.txt', size: 0n, typeflag: TYPE_FILE })

    const streamBytes = Buffer.concat([
      gHdr, pad512(gPax),
      xHdr, pad512(xPax),
      fHdr, pad512(body),
      new Uint8Array(1024)
    ])

    const entries = []
    for await (const entry of readTarEntries(Readable.from([streamBytes]))) {
      entries.push({
        path: entry.path,
        size: entry.size,
        mode: entry.mode,
        mtimeMs: entry.mtime.getTime(),
        text: (await collect(entry)).toString()
      })
    }
    assert.equal(entries.length, 1)
    assert.equal(entries[0].path, 'override/🚀.txt')
    assert.equal(entries[0].size, body.byteLength)
    assert.equal(entries[0].mtimeMs, 1700000000500)
    assert.equal(entries[0].text, 'hello-pax-override')

    // Invalid PAX size override
    const badSizePax = encodePaxRecords({ size: 'not-a-number' })
    const badSizeTar = Buffer.concat([
      encodeUstarHeader({ path: 'Pax', size: BigInt(badSizePax.byteLength), typeflag: TYPE_PAX }),
      pad512(badSizePax),
      encodeUstarHeader({ path: 'a.txt', size: 0n, typeflag: TYPE_FILE })
    ])
    await assert.rejects(async () => {
      for await (const _ of readTarEntries(Readable.from([badSizeTar]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // Invalid PAX mtime override
    const badTimePax = encodePaxRecords({ mtime: 'nan-time' })
    const badTimeTar = Buffer.concat([
      encodeUstarHeader({ path: 'Pax', size: BigInt(badTimePax.byteLength), typeflag: TYPE_PAX }),
      pad512(badTimePax),
      encodeUstarHeader({ path: 'a.txt', size: 0n, typeflag: TYPE_FILE })
    ])
    await assert.rejects(async () => {
      for await (const _ of readTarEntries(Readable.from([badTimeTar]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // PAX Tar-Slip path override
    const slipPax = encodePaxRecords({ path: '../../etc/passwd' })
    const slipTar = Buffer.concat([
      encodeUstarHeader({ path: 'Pax', size: BigInt(slipPax.byteLength), typeflag: TYPE_PAX }),
      pad512(slipPax),
      encodeUstarHeader({ path: 'safe.txt', size: 0n, typeflag: TYPE_FILE })
    ])
    await assert.rejects(async () => {
      for await (const _ of readTarEntries(Readable.from([slipTar]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL)

    // Corrupt gzip stream in readTarGzEntries
    await assert.rejects(async () => {
      for await (const _ of readTarGzEntries(Readable.from([Buffer.from('not-gzip')]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)
  })

  it('auto-drains skipped entries across 19-byte trickle chunks and filters AppleDouble headers optionally', async () => {
    const appleDoubleBody = Buffer.from([
      0x00, 0x05, 0x16, 0x07, 0x00, 0x02, 0x00, 0x00,
      0x4d, 0x61, 0x63, 0x20, 0x4f, 0x53, 0x20, 0x58
    ])
    const adHdr = encodeUstarHeader({ path: 'dir/._real.txt', size: BigInt(appleDoubleBody.length), typeflag: TYPE_FILE })
    const skipBody = Buffer.alloc(1500, 0x78)
    const skipHdr = encodeUstarHeader({ path: 'dir/skip.bin', size: BigInt(skipBody.length), typeflag: TYPE_FILE })
    const realBody = Buffer.from('kept-payload')
    const realHdr = encodeUstarHeader({ path: 'dir/real.txt', size: BigInt(realBody.length), typeflag: TYPE_FILE })

    const raw = Buffer.concat([
      adHdr, pad512(appleDoubleBody),
      skipHdr, pad512(skipBody),
      realHdr, pad512(realBody)
    ])

    const trickle = []
    for (let i = 0; i < raw.length; i += 19) {
      trickle.push(raw.subarray(i, Math.min(i + 19, raw.length)))
    }

    const defaultSeen = []
    for await (const entry of readTarEntries(Readable.from(trickle))) {
      if (entry.path === 'dir/skip.bin') {
        assert.equal(entry.consumed, false)
        await entry[Symbol.asyncDispose]()
        assert.equal(entry.consumed, true)
        continue
      }
      defaultSeen.push({ path: entry.path, text: (await collect(entry)).toString() })
    }
    assert.deepEqual(defaultSeen, [{ path: 'dir/real.txt', text: 'kept-payload' }])

    const withAd = []
    for await (const entry of readTarEntries(Readable.from([raw]), { includeAppleDouble: true })) {
      withAd.push(entry.path)
    }
    assert.deepEqual(withAd, ['dir/._real.txt', 'dir/skip.bin', 'dir/real.txt'])
  })
})
