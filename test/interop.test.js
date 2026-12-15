import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, writeFile, readFile, rm } from 'node:fs/promises'
import { createReadStream, createWriteStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { createZipWriter, readZipEntries, createTarGzWriter, readTarGzEntries } from '../index.js'

const hasUnzip = spawnSync('unzip', ['-v'], { stdio: 'ignore' }).status === 0
const hasZip = spawnSync('zip', ['-v'], { stdio: 'ignore' }).status === 0
const hasTar = spawnSync('tar', ['--version'], { stdio: 'ignore' }).status === 0

describe('Native OS Binary Interop (unzip / zip / tar)', () => {
  it('writes ZIP64 archive validated by native `unzip -t` and extracted accurately', { skip: !hasUnzip }, async () => {
    const dir = await mkdtemp(join(tmpdir(), 'zp64-zip-'))
    try {
      const zipPath = join(dir, 'out.zip')
      const writer = createZipWriter()
      const pipePromise = pipeline(writer, createWriteStream(zipPath))

      await writer.add('readme.md', '# zp64 interop\n')
      await writer.add('sub/data.bin', Buffer.alloc(100_000, 0x5a))
      await writer.finalize()
      await pipePromise

      const testRes = spawnSync('unzip', ['-t', zipPath], { encoding: 'utf8' })
      assert.equal(testRes.status, 0, testRes.stderr || testRes.stdout)

      const outDir = join(dir, 'extracted')
      const extRes = spawnSync('unzip', ['-q', zipPath, '-d', outDir])
      assert.equal(extRes.status, 0)
      assert.equal(await readFile(join(outDir, 'readme.md'), 'utf8'), '# zp64 interop\n')
      assert.equal((await readFile(join(outDir, 'sub/data.bin'))).length, 100_000)
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('reads ZIP archive produced by native `zip` binary', { skip: !hasZip }, async () => {
    const dir = await mkdtemp(join(tmpdir(), 'zp64-nativezip-'))
    try {
      await writeFile(join(dir, 'native.txt'), 'created-by-infozip')
      const zipPath = join(dir, 'native.zip')
      assert.equal(spawnSync('zip', ['-q', zipPath, 'native.txt'], { cwd: dir }).status, 0)

      const found = []
      for await (const entry of readZipEntries(createReadStream(zipPath))) {
        const chunks = []
        for await (const c of entry) chunks.push(c)
        found.push({ path: entry.path, body: Buffer.concat(chunks).toString() })
      }
      assert.deepEqual(found, [{ path: 'native.txt', body: 'created-by-infozip' }])
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('round-trips PAX .tar.gz in both directions with native `tar -xzf` and `tar -czf`', { skip: !hasTar }, async () => {
    const dir = await mkdtemp(join(tmpdir(), 'zp64-tar-'))
    try {
      // 1) zp64 -> native tar -xzf
      const tgzPath = join(dir, 'from-zp64.tar.gz')
      const writer = createTarGzWriter()
      const pipe = pipeline(writer, createWriteStream(tgzPath))
      const deepName = 'alpha/' + 'long-dir-name-'.repeat(7) + '/payload.txt'
      await writer.add(deepName, 'pax-interop-verified')
      await writer.finalize()
      await pipe

      const outDir = join(dir, 'untarred')
      await writeFile(join(dir, 'src.txt'), 'from-bsd-or-gnu-tar')
      assert.equal(spawnSync('mkdir', ['-p', outDir]).status, 0)
      const untar = spawnSync('tar', ['-xzf', tgzPath, '-C', outDir], { encoding: 'utf8' })
      assert.equal(untar.status, 0, untar.stderr)
      assert.equal(await readFile(join(outDir, deepName), 'utf8'), 'pax-interop-verified')

      // 2) native tar -czf -> zp64 readTarGzEntries
      const nativeTgz = join(dir, 'from-native.tar.gz')
      assert.equal(spawnSync('tar', ['-czf', nativeTgz, '-C', dir, 'src.txt']).status, 0)

      const entries = []
      for await (const entry of readTarGzEntries(createReadStream(nativeTgz))) {
        const chunks = []
        for await (const c of entry) chunks.push(c)
        if (entry.type === 'file') {
          entries.push({ path: entry.path.replace(/^\.\//, ''), body: Buffer.concat(chunks).toString() })
        }
      }
      assert.deepEqual(entries, [{ path: 'src.txt', body: 'from-bsd-or-gnu-tar' }])
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })
})
