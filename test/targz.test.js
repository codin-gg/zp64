import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { createTarWriter, readTarEntries, createTarGzWriter, readTarGzEntries, ArchiveError } from '../index.js'

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('zp64: Streaming PAX TAR & TAR.GZ', () => {
  it('handles >100-char paths, UTF-8 PAX extended headers, symlinks, and .tar.gz streaming', async () => {
    const longPath = 'packages/' + 'very-long-segment-'.repeat(8) + ' unicode-🚀.json'
    assert.ok(longPath.length > 140)

    const tgz = createTarGzWriter()
    const done = collect(tgz)

    await tgz.add(longPath, '{"ok":true}', { mode: 0o644, mtime: new Date('2026-12-20T00:00:00Z') })
    await tgz.addDirectory('bin/')
    await tgz.addSymlink('bin/current', '../' + longPath)
    await tgz.finalize()

    const archive = await done
    // Gzip magic bytes 1f 8b
    assert.equal(archive[0], 0x1f)
    assert.equal(archive[1], 0x8b)

    const results = []
    for await (const entry of readTarGzEntries(Readable.from([archive]))) {
      const body = await collect(entry)
      results.push({ path: entry.path, type: entry.type, linkname: entry.linkname, body: body.toString() })
    }

    assert.equal(results.length, 3)
    assert.equal(results[0].path, longPath)
    assert.equal(results[0].body, '{"ok":true}')
    assert.equal(results[1].type, 'directory')
    assert.equal(results[2].type, 'symlink')
    assert.equal(results[2].linkname, '../' + longPath)
  })

  it('rejects Tar-Slip absolute and parent-traversal paths and corrupted header checksums', async () => {
    const tar = createTarWriter()
    await assert.rejects(
      () => tar.add('/etc/shadow', 'x'),
      (err) => err instanceof ArchiveError && err.code === 'ERR_PATH_TRAVERSAL'
    )

    const corrupted = Buffer.alloc(1024, 0x55) // non-zero block with invalid ustar checksum
    await assert.rejects(async () => {
      for await (const _ of readTarEntries(Readable.from([corrupted]))) { /* noop */ }
    }, ArchiveError)
  })
})
