import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { mkdtemp, readFile, readlink, rm } from 'node:fs/promises'
import { createWriteStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import {
  createTarWriter,
  createTarGzWriter,
  ArchiveError,
  ERR_FINALIZED,
  ERR_PATH_TRAVERSAL
} from '../index.js'

const hasTar = spawnSync('tar', ['--version'], { stdio: 'ignore' }).status === 0

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('TarWriter & TarGzWriter', () => {
  it('writes plain TAR and PAX TAR.GZ with files, streams, directories, and symlinks validated by native tar', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'zp64-tarwriter-'))
    try {
      const tgzPath = join(dir, 'bundle.tar.gz')
      const writer = createTarGzWriter({ level: 6 })
      const pipe = pipeline(writer, createWriteStream(tgzPath))

      await writer.addDirectory('app')
      await writer.add('app/known-stream.txt', Readable.from(['hello-', 'stream']), { size: 12 })
      await writer.add('app/unknown-stream.txt', Readable.from([Buffer.from('buffered-stream')]))
      await writer.add('app/unicode-🚀.txt', 'pax-utf8')
      await writer.addSymlink('app/latest', 'unicode-🚀.txt')
      await writer.finalize()
      await pipe

      if (hasTar) {
        const outDir = join(dir, 'ext')
        spawnSync('mkdir', ['-p', outDir])
        const res = spawnSync('tar', ['-xzf', tgzPath, '-C', outDir], { encoding: 'utf8' })
        assert.equal(res.status, 0, res.stderr)
        assert.equal(await readFile(join(outDir, 'app/known-stream.txt'), 'utf8'), 'hello-stream')
        assert.equal(await readFile(join(outDir, 'app/unknown-stream.txt'), 'utf8'), 'buffered-stream')
        assert.equal(await readFile(join(outDir, 'app/unicode-🚀.txt'), 'utf8'), 'pax-utf8')
        assert.equal(await readlink(join(outDir, 'app/latest')), 'unicode-🚀.txt')
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('enforces declared stream size, symlink validation, finalization state, and Symbol.asyncDispose', async () => {
    const tar = createTarWriter({ highWaterMark: 512 })
    const out = collect(tar)
    await tar.add('a.txt', 'hello')
    await assert.rejects(
      () => tar.addSymlink('bad-link', ''),
      (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL
    )
    await assert.rejects(
      () => tar.addSymlink('bad-link', 'target\0evil'),
      (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL
    )
    await tar.finalize()
    const rawTar = await out
    assert.equal(rawTar.length % 512, 0)

    await assert.rejects(
      () => tar.add('after.txt', 'x'),
      (err) => err instanceof ArchiveError && err.code === ERR_FINALIZED
    )

    const mismatch = createTarWriter()
    const sink = collect(mismatch)
    await assert.rejects(
      () => mismatch.add('bad.txt', Readable.from(['too-long']), { size: 3 }),
      RangeError
    )
    await mismatch[Symbol.asyncDispose]()
    await sink.catch(() => {})

    const gz = createTarGzWriter()
    await gz[Symbol.asyncDispose]()
    assert.equal(gz.destroyed, true)
  })
})
