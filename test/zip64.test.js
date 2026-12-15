import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { createZipWriter, readZipEntries, ArchiveError } from '../index.js'

async function collect (iterable) {
  const chunks = []
  for await (const chunk of iterable) chunks.push(Buffer.from(chunk))
  return Buffer.concat(chunks)
}

describe('zp64: Streaming ZIP64 Reader & Writer', () => {
  it('streams multiple UTF-8 entries, directories, and unknown-length async streams with ZIP64 descriptors', async () => {
    const writer = createZipWriter()

    const outputPromise = collect(writer)

    await writer.add('hello.txt', 'Ciao da Sliema 🇲🇹')
    await writer.addDirectory('nested/deep/')
    await writer.add('nested/deep/streamed.bin', Readable.from([
      Buffer.alloc(40_000, 0x41),
      Buffer.alloc(35_000, 0x42)
    ]), { level: 6, mode: 0o755 })
    await writer.add('raw.dat', Buffer.from([0, 1, 2, 3, 4]), { store: true })
    await writer.finalize()

    const zipBuffer = await outputPromise

    // Verify ZIP64 EOCD signature (0x06064b50 -> 50 4b 06 06) is present
    assert.ok(zipBuffer.includes(Buffer.from([0x50, 0x4b, 0x06, 0x06])))

    const seen = new Map()
    for await (const entry of readZipEntries(Readable.from([zipBuffer]))) {
      const data = await collect(entry)
      seen.set(entry.path, { entry, data })
    }

    assert.equal(seen.get('hello.txt').data.toString('utf8'), 'Ciao da Sliema 🇲🇹')
    assert.equal(seen.get('nested/deep/').entry.type, 'directory')
    assert.equal(seen.get('nested/deep/streamed.bin').data.length, 75_000)
    assert.equal(seen.get('nested/deep/streamed.bin').data[0], 0x41)
    assert.equal(seen.get('nested/deep/streamed.bin').data[74_999], 0x42)
    assert.deepEqual([...seen.get('raw.dat').data], [0, 1, 2, 3, 4])
  })

  it('reassembles 17-byte trickle chunks cleanly and blocks Zip-Slip path traversal', async () => {
    const writer = createZipWriter()
    const out = collect(writer)
    await writer.add('safe/file.txt', 'trickle-ok')
    await writer.finalize()
    const buf = await out

    const pieces = []
    for (let i = 0; i < buf.length; i += 17) {
      pieces.push(buf.subarray(i, Math.min(i + 17, buf.length)))
    }

    const entries = []
    for await (const entry of readZipEntries(Readable.from(pieces))) {
      entries.push({ path: entry.path, text: (await collect(entry)).toString() })
    }
    assert.deepEqual(entries, [{ path: 'safe/file.txt', text: 'trickle-ok' }])

    // Zip-Slip rejection on add & read
    const badWriter = createZipWriter()
    await assert.rejects(
      () => badWriter.add('../../etc/passwd', 'nope'),
      (err) => err instanceof ArchiveError && err.code === 'ERR_PATH_TRAVERSAL'
    )
  })
})
