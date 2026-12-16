import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createWriteStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { createZipWriter, ArchiveError, ERR_FINALIZED } from '../index.js'

const hasUnzip = spawnSync('unzip', ['-v'], { stdio: 'ignore' }).status === 0

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('ZipWriter', () => {
  it('streams deflated, stored, and directory entries with backpressure and validates via unzip -t', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'zp64-writer-test-'))
    try {
      const zipPath = join(dir, 'test.zip')
      const writer = createZipWriter({ highWaterMark: 1024, level: 6, comment: 'archive-comment' })
      const pipe = pipeline(writer, createWriteStream(zipPath))

      await writer.addDirectory('docs')
      await writer.add('docs/hello.txt', 'Hello ZIP64! 🇲🇹', {
        mtime: new Date('2026-12-20T12:00:00Z'),
        comment: 'greeting'
      })
      await writer.add('raw/empty.bin', new Uint8Array(0), { store: true })
      await writer.add('raw/chunks.txt', ['chunk-1-', Buffer.from('chunk-2')])
      await writer.add('big/data.bin', Readable.from([
        Buffer.alloc(32_768, 0x61),
        Buffer.alloc(32_768, 0x62)
      ]))
      assert.equal(writer.entryCount, 5)
      await writer.finalize()
      await pipe
      assert.equal(writer.bytesWritten > 100n, true)

      if (hasUnzip) {
        const res = spawnSync('unzip', ['-t', zipPath], { encoding: 'utf8' })
        assert.equal(res.status, 0, res.stderr || res.stdout)
        const outDir = join(dir, 'out')
        assert.equal(spawnSync('unzip', ['-q', zipPath, '-d', outDir]).status, 0)
        assert.equal(await readFile(join(outDir, 'docs/hello.txt'), 'utf8'), 'Hello ZIP64! 🇲🇹')
        assert.equal(await readFile(join(outDir, 'raw/chunks.txt'), 'utf8'), 'chunk-1-chunk-2')
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('enforces finalization state, rejects invalid sources, and supports Symbol.asyncDispose', async () => {
    const writer = createZipWriter()
    const out = collect(writer)
    await writer.finalize()
    const emptyZip = await out
    assert.equal(emptyZip.includes(Buffer.from([0x50, 0x4b, 0x06, 0x06])), true)

    await assert.rejects(
      () => writer.add('after.txt', 'no'),
      (err) => err instanceof ArchiveError && err.code === ERR_FINALIZED
    )
    await assert.rejects(
      () => writer.addDirectory('after/'),
      (err) => err instanceof ArchiveError && err.code === ERR_FINALIZED
    )
    await assert.rejects(
      () => writer.finalize(),
      (err) => err instanceof ArchiveError && err.code === ERR_FINALIZED
    )

    const w2 = createZipWriter()
    await assert.rejects(() => w2.add('bad.bin', 12345), TypeError)
    await assert.rejects(() => w2.add('bad2.bin', [12345]), TypeError)
    await w2[Symbol.asyncDispose]()
    assert.equal(w2.destroyed, true)
  })
})
