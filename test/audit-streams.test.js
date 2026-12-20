import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { Readable } from 'node:stream'
import { InflateRaw, DeflateRaw, Gzip, Gunzip, deflateRawSync, crc32 } from 'node:zlib'
import { randomBytes } from 'node:crypto'
import {
  createZipWriter,
  readZipEntries,
  createTarGzWriter,
  readTarGzEntries,
  ArchiveError
} from '../index.js'
import { FLAG_UTF8, METHOD_DEFLATE, encodeLocalFileHeader } from '../lib/zip-headers.js'

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

function trackZlibHandles () {
  const handles = []
  const seen = new WeakSet()
  const origOn = EventEmitter.prototype.on
  EventEmitter.prototype.on = function (ev, fn) {
    const isZlib = this instanceof InflateRaw || this instanceof DeflateRaw ||
      this instanceof Gzip || this instanceof Gunzip
    if (isZlib && !seen.has(this)) {
      seen.add(this)
      handles.push(this)
    }
    return origOn.call(this, ev, fn)
  }
  return {
    handles,
    restore () {
      EventEmitter.prototype.on = origOn
    }
  }
}

describe('Stream Backpressure, Skip/Break Hygiene & Zlib Handle Cleanup', () => {
  it('closes all native Zlib handles on 5-entry skip / partial-break / read / outer-break loops', async () => {
    const payloads = Array.from({ length: 5 }, (_, i) => randomBytes(80_000 + i * 1000))
    const bigRand = randomBytes(150_000)
    const compRand = deflateRawSync(bigRand)
    const tracker = trackZlibHandles()

    try {
      // 1) Build 5-entry ZIP64 archive
      const zw = createZipWriter({ level: 1 })
      const zipDone = collect(zw)
      for (let i = 0; i < 5; i++) {
        await zw.add(`entry-${i + 1}.bin`, Readable.from([
          payloads[i].subarray(0, 40_000),
          payloads[i].subarray(40_000)
        ]))
      }
      await zw.finalize()
      const zipBuf = await zipDone

      // Trickle in 4 KB pieces so entry-4 is mid-inflate when we break!
      const zipPieces = []
      for (let i = 0; i < zipBuf.length; i += 4096) {
        zipPieces.push(zipBuf.subarray(i, Math.min(i + 4096, zipBuf.length)))
      }

      let entry3Zip = null
      let idx = 0
      for await (const entry of readZipEntries(Readable.from(zipPieces))) {
        idx++
        if (idx === 1) continue // #1 skipped completely
        if (idx === 2) {
          let c = 0
          for await (const chunk of entry) {
            assert.ok(chunk.byteLength > 0)
            if (++c === 1) break // #2 broken after 1 chunk
          }
          continue
        }
        if (idx === 3) {
          entry3Zip = await collect(entry) // #3 read in full
          continue
        }
        if (idx === 4) {
          let c = 0
          for await (const chunk of entry) {
            assert.ok(chunk.byteLength > 0)
            if (++c === 1) break
          }
          break // #4 outer loop terminates via break!
        }
      }
      assert.deepEqual(entry3Zip, payloads[2])

      // 2) Build 5-entry .tar.gz archive and run identical skip/break loop
      const tw = createTarGzWriter({ level: 1 })
      const tarDone = collect(tw)
      for (let i = 0; i < 5; i++) {
        await tw.add(`item-${i + 1}.bin`, payloads[i])
      }
      await tw.finalize()
      const tgzBuf = await tarDone

      const tgzPieces = []
      for (let i = 0; i < tgzBuf.length; i += 4096) {
        tgzPieces.push(tgzBuf.subarray(i, Math.min(i + 4096, tgzBuf.length)))
      }

      let entry3Tar = null
      let tidx = 0
      for await (const entry of readTarGzEntries(Readable.from(tgzPieces))) {
        tidx++
        if (tidx === 1) continue
        if (tidx === 2) {
          let c = 0
          for await (const chunk of entry) {
            assert.ok(chunk.byteLength > 0)
            if (++c === 1) break
          }
          continue
        }
        if (tidx === 3) {
          entry3Tar = await collect(entry)
          continue
        }
        if (tidx === 4) break
      }
      assert.deepEqual(entry3Tar, payloads[2])

      await new Promise((resolve) => setTimeout(resolve, 20))
      assert.ok(tracker.handles.length >= 10)
      for (const h of tracker.handles) {
        assert.equal(h.closed, true, `Leaked native Zlib handle (${h.constructor.name})`)
      }

      // 3) Upfront-sized >64KB entry over paused network Readable broken after 1 chunk + outer break!
      const lfhKnown = encodeLocalFileHeader({
        nameBytes: Buffer.from('known.bin'),
        extraBytes: new Uint8Array(0),
        flags: FLAG_UTF8,
        method: METHOD_DEFLATE,
        dosTime: 0,
        dosDate: 0x21,
        crc32: crc32(bigRand),
        compressedSize: compRand.length,
        uncompressedSize: bigRand.length,
        versionNeeded: 20
      })
      const slowSocket = new Readable({ read () {} })
      slowSocket.push(Buffer.concat([lfhKnown, compRand.subarray(0, 32_768)]))
      for await (const entry of readZipEntries(slowSocket)) {
        let count = 0
        for await (const chunk of entry) {
          assert.ok(chunk.byteLength > 0)
          if (++count === 1) break
        }
        if (entry.path === 'known.bin') break
      }
      await new Promise((resolve) => setTimeout(resolve, 20))
      for (const h of tracker.handles) {
        assert.equal(h.closed, true, `Leaked native Zlib handle on partial outer break (${h.constructor.name})`)
      }
    } finally {
      tracker.restore()
    }
  })

  it('enforces maxEntries and maxUncompressedBytes zip-bomb / tar-bomb limits with ERR_LIMIT_EXCEEDED', async () => {
    const zw = createZipWriter({ level: 9 })
    const zipDone = collect(zw)
    await zw.add('small-1.txt', 'hello')
    await zw.add('small-2.txt', 'world')
    await zw.add('bomb.bin', Buffer.alloc(400_000, 0)) // compresses to ~450 bytes!
    await zw.finalize()
    const zipBomb = await zipDone

    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([zipBomb]), { maxEntries: 2 })) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === 'ERR_LIMIT_EXCEEDED')

    await assert.rejects(async () => {
      for await (const entry of readZipEntries(Readable.from([zipBomb]), { maxUncompressedBytes: 64_000 })) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === 'ERR_LIMIT_EXCEEDED')

    const tw = createTarGzWriter({ level: 9 })
    const tarDone = collect(tw)
    await tw.add('a.txt', '1')
    await tw.add('b.txt', '2')
    await tw.add('big.bin', Buffer.alloc(200_000, 0))
    await tw.finalize()
    const tarBomb = await tarDone

    await assert.rejects(async () => {
      for await (const _ of readTarGzEntries(Readable.from([tarBomb]), { maxEntries: 2 })) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === 'ERR_LIMIT_EXCEEDED')

    await assert.rejects(async () => {
      for await (const entry of readTarGzEntries(Readable.from([tarBomb]), { maxUncompressedBytes: 50_000 })) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === 'ERR_LIMIT_EXCEEDED')
  })
})
