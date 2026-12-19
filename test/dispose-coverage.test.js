import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { crc32 } from 'node:zlib'
import {
  ChunkQueue,
  createZipWriter,
  readZipEntries,
  createTarWriter,
  createTarGzWriter,
  readTarEntries,
  readTarGzEntries,
  ArchiveError,
  ERR_CORRUPT_ARCHIVE,
  ERR_PATH_TRAVERSAL
} from '../index.js'
import {
  FLAG_DATA_DESCRIPTOR,
  FLAG_UTF8,
  METHOD_STORE,
  METHOD_DEFLATE,
  encodeZip64Extra,
  encodeLocalFileHeader
} from '../lib/zip-headers.js'
import { TYPE_SYMLINK, encodeUstarHeader } from '../lib/tar-headers.js'
import { verifyEntryIntegrity, readDataDescriptor } from '../lib/zip-payload.js'
import { StreamBufferReader } from '../lib/buffer-reader.js'

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('Symbol.asyncDispose & error branch coverage', () => {
  it('cleans up writers, readers, entries, and queues via Symbol.asyncDispose', async () => {
    // ChunkQueue error thrown on subsequent next() call
    const q = new ChunkQueue()
    q.fail(new Error('pre-failed'))
    q.fail(new Error('ignored-second-fail'))
    q.close()
    await assert.rejects(() => q.next(), /pre-failed/)

    // ZipWriter mid-deflate disposal & idempotent second dispose
    const zw = createZipWriter()
    let releaseSource
    const slowSource = {
      async * [Symbol.asyncIterator] () {
        yield Buffer.from('start-chunk')
        await new Promise((resolve) => { releaseSource = resolve })
      }
    }
    const addPromise = zw.add('slow.txt', slowSource)
    await new Promise((resolve) => setTimeout(resolve, 10))
    await zw[Symbol.asyncDispose]()
    await zw[Symbol.asyncDispose]()
    releaseSource()
    await addPromise.catch(() => {})

    // ZipWriter source error during deflate
    const zwErr = createZipWriter()
    const failSource = {
      async * [Symbol.asyncIterator] () {
        yield Buffer.from('part-1')
        throw new Error('upstream-read-error')
      }
    }
    await assert.rejects(() => zwErr.add('fail.txt', failSource), /upstream-read-error/)
    await zwErr[Symbol.asyncDispose]()

    // ZipEntry & readZipEntries asyncDispose
    const validZw = createZipWriter()
    const zipOut = collect(validZw)
    await validZw.add('one.txt', '111')
    await validZw.add('two.txt', '222')
    await validZw.finalize()
    const zipBuf = await zipOut

    const zipGen = readZipEntries(Readable.from([zipBuf]))
    const firstZip = (await zipGen.next()).value
    await firstZip[Symbol.asyncDispose]()
    await zipGen[Symbol.asyncDispose]()

    // TarWriter, TarEntry & readTarGzEntries asyncDispose
    const tw = createTarGzWriter()
    const tarOut = collect(tw)
    await tw.add('a.txt', Buffer.alloc(120_000, 0x43))
    await tw.add('b.txt', 'second')
    await tw.finalize()
    const tgzBuf = await tarOut
    await tw[Symbol.asyncDispose]()

    const tgzGen = readTarGzEntries(Readable.from([tgzBuf]))
    const firstTar = (await tgzGen.next()).value
    // Concurrent iteration rejection on TarEntry
    const iter1 = firstTar[Symbol.asyncIterator]()
    const step1 = iter1.next()
    await assert.rejects(async () => {
      for await (const _ of firstTar) { /* concurrent */ }
    }, /already being iterated/)
    await step1
    await firstTar[Symbol.asyncDispose]()
    await tgzGen[Symbol.asyncDispose]()
  })

  it('covers ZIP payload corruption, size mismatch, truncated descriptors, and >64KB stored Bit-3 streaming', async () => {
    // Size mismatch in verifyEntryIntegrity & EOF in readDataDescriptor
    assert.throws(
      () => verifyEntryIntegrity(0, 1n, 2n, { crc32: 0, compressedSize: 1n, uncompressedSize: 9n }),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )
    const emptyReader = new StreamBufferReader([])
    await assert.rejects(
      () => readDataDescriptor(emptyReader, true),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )

    // Empty ZIP stream -> EOF before Central Directory
    await assert.rejects(async () => {
      for await (const _ of readZipEntries(Readable.from([]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // >64KB Bit-3 stored entry exercises safe prefix flushing + round-trip
    const bigStoredWriter = createZipWriter()
    const bigOut = collect(bigStoredWriter)
    const bigBuf = Buffer.alloc(90_000, 0x53)
    await bigStoredWriter.add('large.raw', bigBuf, { store: true })
    await bigStoredWriter.finalize()
    const bigArchive = await bigOut

    for await (const entry of readZipEntries(Readable.from([bigArchive]))) {
      const data = await collect(entry)
      assert.equal(data.length, 90_000)
    }

    // Truncated Bit-3 stored entry (missing Data Descriptor)
    await assert.rejects(async () => {
      for await (const entry of readZipEntries(Readable.from([bigArchive.subarray(0, 200)]))) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // Corrupt upfront-sized deflate payload & truncated Bit-3 deflate payload
    const badDeflate = Buffer.from([0xff, 0xff, 0xff, 0xff])
    const knownBadLfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('bad.bin'),
      extraBytes: new Uint8Array(0),
      flags: FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0,
      dosDate: 0x21,
      crc32: crc32(badDeflate),
      compressedSize: badDeflate.length,
      uncompressedSize: 10,
      versionNeeded: 20
    })
    await assert.rejects(async () => {
      for await (const entry of readZipEntries(Readable.from([Buffer.concat([knownBadLfh, badDeflate])]))) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    const bit3TruncLfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('trunc.bin'),
      extraBytes: encodeZip64Extra(),
      flags: FLAG_DATA_DESCRIPTOR | FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0,
      dosDate: 0x21
    })
    await assert.rejects(async () => {
      for await (const entry of readZipEntries(Readable.from([bit3TruncLfh]))) {
        await collect(entry)
      }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // Upfront-sized ZIP64 stored entry (LFH sizes = 0xFFFFFFFF + 0x0001 extra)
    const z64Payload = Buffer.from('zip64-upfront')
    const z64Lfh = encodeLocalFileHeader({
      nameBytes: Buffer.from('z64.txt'),
      extraBytes: encodeZip64Extra({
        uncompressedSize: BigInt(z64Payload.length),
        compressedSize: BigInt(z64Payload.length)
      }),
      flags: FLAG_UTF8,
      method: METHOD_STORE,
      dosTime: 0,
      dosDate: 0x21,
      crc32: crc32(z64Payload)
    })
    const cdEnd = Buffer.from([0x50, 0x4b, 0x05, 0x06, ...new Uint8Array(18)])
    for await (const entry of readZipEntries(Readable.from([Buffer.concat([z64Lfh, z64Payload, cdEnd])]))) {
      assert.equal((await collect(entry)).toString(), 'zip64-upfront')
    }
  })

  it('covers TAR symlink NUL-byte PAX rejection and gunzip upstream error propagation', async () => {
    // PAX linkpath with NUL byte rejected with ERR_PATH_TRAVERSAL
    const symHdr = encodeUstarHeader({ path: 'lnk', typeflag: TYPE_SYMLINK, linkname: 'ok' })
    const paxRec = Buffer.from('16 linkpath=a\0b\n')
    const paxPad = Buffer.alloc(512)
    paxRec.copy(paxPad)
    const paxHdr = encodeUstarHeader({ path: 'Pax', size: BigInt(paxRec.length), typeflag: 'x' })
    await assert.rejects(async () => {
      for await (const _ of readTarEntries(Readable.from([Buffer.concat([paxHdr, paxPad, symHdr])]))) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL)

    // Upstream asyncIterable error inside readTarGzEntries
    const failingStream = {
      async * [Symbol.asyncIterator] () {
        throw new ArchiveError('upstream failed', ERR_CORRUPT_ARCHIVE)
      }
    }
    await assert.rejects(async () => {
      for await (const _ of readTarGzEntries(failingStream)) { /* noop */ }
    }, (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE)

    // Large TarGzWriter with small highWaterMark exercises gzip drain/pause backpressure
    const tgz = createTarWriter({ gzip: true, highWaterMark: 512 })
    const sink = collect(tgz)
    await tgz.add('big.bin', Buffer.alloc(200_000, 0x5a))
    await tgz.finalize()
    const compressed = await sink
    assert.equal(compressed[0], 0x1f)
  })
})
