import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { deflateRawSync, crc32 } from 'node:zlib'
import { mkdtemp, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { createZipWriter, readZipEntries } from '../index.js'
import { FLAG_UTF8, METHOD_STORE, METHOD_DEFLATE, encodeLocalFileHeader } from '../lib/zip-headers.js'

const hasUnzip = spawnSync('unzip', ['-v'], { stdio: 'ignore' }).status === 0

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('ZIP64 Adversarial Audit: Nested Spoofing & Wild Bit-3 Compatibility', () => {
  it('survives complete nested .zip archives and spoofed DD boundaries inside Bit-3 stored entries', async () => {
    const innerWriter = createZipWriter()
    const innerOut = collect(innerWriter)
    await innerWriter.add('inner-stored.txt', 'inner-raw-payload', { store: true })
    await innerWriter.add('inner-deflated.txt', 'inner-compressed-payload')
    await innerWriter.finalize()
    const innerZip = await innerOut

    // Spoofed Data Descriptor at exact running offset 16 with wrong CRC + valid LFH_SIG trailer
    const spoofPrefix = Buffer.alloc(16, 0x41)
    const spoofDd = Buffer.alloc(28)
    spoofDd.writeUInt32LE(0x08074b50, 0)
    spoofDd.writeUInt32LE(0xdeadbeef, 4)
    spoofDd.writeBigUInt64LE(16n, 8)
    spoofDd.writeBigUInt64LE(16n, 16)
    spoofDd.writeUInt32LE(0x04034b50, 24)
    const adversarial = Buffer.concat([spoofPrefix, spoofDd, innerZip])

    const outerWriter = createZipWriter()
    const outerOut = collect(outerWriter)
    await outerWriter.add('bundle.zip', innerZip, { store: true })
    await outerWriter.add('spoof.bin', adversarial, { store: true })
    await outerWriter.finalize()
    const outerZip = await outerOut

    const seen = new Map()
    for await (const entry of readZipEntries(Readable.from([outerZip]))) {
      seen.set(entry.path, await collect(entry))
    }
    assert.deepEqual(seen.get('bundle.zip'), innerZip)
    assert.deepEqual(seen.get('spoof.bin'), adversarial)

    // Verify inner archive extracted from outer archive also reads back cleanly
    const innerEntries = []
    for await (const e of readZipEntries(Readable.from([seen.get('bundle.zip')]))) {
      innerEntries.push({ path: e.path, body: (await collect(e)).toString() })
    }
    assert.deepEqual(innerEntries, [
      { path: 'inner-stored.txt', body: 'inner-raw-payload' },
      { path: 'inner-deflated.txt', body: 'inner-compressed-payload' }
    ])
  })

  it('reads 12-byte signatureless and 16-byte signed 32-bit Bit-3 descriptors (Java/Go/Info-ZIP)', async () => {
    const sBody = Buffer.from('java-go-32bit-stored')
    const lfhStore = encodeLocalFileHeader({
      nameBytes: Buffer.from('s32.txt'),
      extraBytes: new Uint8Array(0),
      flags: 0x0008 | FLAG_UTF8,
      method: METHOD_STORE,
      dosTime: 0,
      dosDate: 0x21,
      compressedSize: 0,
      uncompressedSize: 0,
      versionNeeded: 20
    })
    const dd12 = Buffer.alloc(12)
    dd12.writeUInt32LE(crc32(sBody), 0)
    dd12.writeUInt32LE(sBody.length, 4)
    dd12.writeUInt32LE(sBody.length, 8)

    const dBody = Buffer.from('java-go-32bit-deflated-'.repeat(8))
    const dComp = deflateRawSync(dBody)
    const lfhDef1 = encodeLocalFileHeader({
      nameBytes: Buffer.from('d32-sig.txt'),
      extraBytes: new Uint8Array(0),
      flags: 0x0008 | FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0,
      dosDate: 0x21,
      compressedSize: 0,
      uncompressedSize: 0,
      versionNeeded: 20
    })
    const dd16 = Buffer.alloc(16)
    dd16.writeUInt32LE(0x08074b50, 0)
    dd16.writeUInt32LE(crc32(dBody), 4)
    dd16.writeUInt32LE(dComp.length, 8)
    dd16.writeUInt32LE(dBody.length, 12)

    const lfhDef2 = encodeLocalFileHeader({
      nameBytes: Buffer.from('d32-nosig.txt'),
      extraBytes: new Uint8Array(0),
      flags: 0x0008 | FLAG_UTF8,
      method: METHOD_DEFLATE,
      dosTime: 0,
      dosDate: 0x21,
      compressedSize: 0,
      uncompressedSize: 0,
      versionNeeded: 20
    })
    const dd12Def = Buffer.alloc(12)
    dd12Def.writeUInt32LE(crc32(dBody), 0)
    dd12Def.writeUInt32LE(dComp.length, 4)
    dd12Def.writeUInt32LE(dBody.length, 8)

    const cdStub = Buffer.alloc(46)
    cdStub.writeUInt32LE(0x02014b50, 0)
    const raw = Buffer.concat([lfhStore, sBody, dd12, lfhDef1, dComp, dd16, lfhDef2, dComp, dd12Def, cdStub])

    const out = []
    for await (const entry of readZipEntries(Readable.from([raw]))) {
      out.push({ path: entry.path, text: (await collect(entry)).toString() })
    }
    assert.deepEqual(out, [
      { path: 's32.txt', text: 'java-go-32bit-stored' },
      { path: 'd32-sig.txt', text: dBody.toString() },
      { path: 'd32-nosig.txt', text: dBody.toString() }
    ])
  })

  it('round-trips 0-byte stored and deflated streamed entries and passes native unzip -t', async () => {
    const writer = createZipWriter()
    const out = collect(writer)
    await writer.add('empty-stored.bin', '', { store: true })
    await writer.add('empty-deflated.bin', Readable.from([]))
    await writer.add('non-empty.txt', 'ok')
    await writer.finalize()
    const archive = await out

    if (hasUnzip) {
      const dir = await mkdtemp(join(tmpdir(), 'zp64-zero-'))
      try {
        const p = join(dir, 'zero.zip')
        await writeFile(p, archive)
        const res = spawnSync('unzip', ['-t', p], { encoding: 'utf8' })
        assert.equal(res.status, 0, res.stderr || res.stdout)
      } finally {
        await rm(dir, { recursive: true, force: true })
      }
    }

    const entries = []
    for await (const entry of readZipEntries(Readable.from([archive]))) {
      entries.push({ path: entry.path, len: (await collect(entry)).length })
    }
    assert.deepEqual(entries, [
      { path: 'empty-stored.bin', len: 0 },
      { path: 'empty-deflated.bin', len: 0 },
      { path: 'non-empty.txt', len: 2 }
    ])
  })
})
