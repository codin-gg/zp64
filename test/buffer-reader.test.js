import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { Readable } from 'node:stream'
import {
  StreamBufferReader,
  ChunkQueue,
  ArchiveError,
  ERR_CORRUPT_ARCHIVE
} from '../index.js'
import { waitStreamDrain } from '../lib/chunk-queue.js'

describe('StreamBufferReader & ChunkQueue', () => {
  it('reads exact spans, peeks, skips, and scans 4-byte signatures across 3-byte trickle chunks', async () => {
    const payload = Buffer.from([
      0xaa, 0xbb, 0xcc, 0xdd, 0xee,
      0x50, 0x4b, 0x07, 0x08,
      0x11, 0x22, 0x33, 0x44
    ])
    const chunks = [new Uint8Array(0)]
    for (let i = 0; i < payload.length; i += 3) {
      chunks.push(payload.subarray(i, Math.min(i + 3, payload.length)))
    }

    const reader = new StreamBufferReader(Readable.from(chunks))
    assert.deepEqual([...(await reader.peek(4))], [0xaa, 0xbb, 0xcc, 0xdd])
    assert.equal(reader.bufferedLength >= 4, true)

    assert.deepEqual([...(await reader.readExact(2))], [0xaa, 0xbb])
    await reader.skip(2) // skips 0xcc, 0xdd

    const sigOffset = await reader.indexOfSignature(0x08074b50)
    assert.equal(sigOffset, 1) // 0xee is before 50 4b 07 08

    assert.deepEqual([...(await reader.readExact(1))], [0xee])
    assert.equal(await reader.indexOfSignature(new Uint8Array([0x50, 0x4b, 0x07, 0x08])), 0)
    await reader.skip(4)
    assert.deepEqual([...(await reader.readUpTo(10))], [0x11, 0x22, 0x33, 0x44])
    assert.equal((await reader.readUpTo(10)).byteLength, 0)
    assert.equal(await reader.peek(1), null)
    assert.equal(await reader.peekChunk(), null)
    assert.equal(reader.eof, true)
  })

  it('supports sync iterables, string chunks, maxBytes scan cap, errors, and Symbol.asyncDispose', async () => {
    const syncReader = new StreamBufferReader(['hello', ' ', 'world'])
    assert.equal(Buffer.from(await syncReader.readExact(5)).toString(), 'hello')
    assert.equal((await syncReader.peek(0)).byteLength, 0)
    assert.equal((await syncReader.readExact(0)).byteLength, 0)
    assert.equal((await syncReader.readUpTo(0)).byteLength, 0)
    assert.equal(await syncReader.indexOfSignature(new Uint8Array(0)), 0)
    assert.equal(await syncReader.indexOfSignature(0x08074b50, { maxBytes: 4 }), -1)

    await assert.rejects(
      () => syncReader.readExact(100),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )
    await assert.rejects(
      () => syncReader.skip(100),
      (err) => err instanceof ArchiveError && err.code === ERR_CORRUPT_ARCHIVE
    )

    let returned = false
    const customIterable = {
      [Symbol.asyncIterator] () {
        return {
          async next () { return { value: new Uint8Array([1, 2, 3]), done: false } },
          async return () { returned = true; return { done: true } }
        }
      }
    }
    const disposable = new StreamBufferReader(customIterable)
    assert.equal((await disposable.peekChunk()).byteLength, 3)
    await disposable[Symbol.asyncDispose]()
    assert.equal(returned, true)

    assert.throws(() => new StreamBufferReader(123), TypeError)
    await assert.rejects(() => disposable.indexOfSignature('bad'), TypeError)
  })

  it('queues, awaits, fails, and disposes chunks via ChunkQueue', async () => {
    const q = new ChunkQueue()
    const nextPromise = q.next()
    q.push(new Uint8Array([1, 2]))
    q.push(new Uint8Array([3]))
    assert.deepEqual([...(await nextPromise).value], [1, 2])
    q.close()
    q.push(new Uint8Array([99])) // ignored after close

    const rest = []
    for await (const item of q) rest.push([...item])
    assert.deepEqual(rest, [[3]])
    assert.equal(q.closed, true)

    const errQueue = new ChunkQueue()
    const pending = errQueue.next()
    errQueue.fail(new Error('boom'))
    await assert.rejects(() => pending, /boom/)

    const dispQueue = new ChunkQueue()
    dispQueue.push(new Uint8Array([7]))
    await dispQueue[Symbol.asyncDispose]()
    assert.equal((await dispQueue.next()).done, true)

    // Verify O(1) head compaction (>128 queued items) and zero listener leaks on waitStreamDrain
    const bigQ = new ChunkQueue()
    for (let i = 0; i < 150; i++) bigQ.push(i)
    for (let i = 0; i < 100; i++) assert.equal((await bigQ.next()).value, i)
    for (let i = 100; i < 150; i++) assert.equal((await bigQ.next()).value, i)

    const fakeStream = new EventEmitter()
    for (let i = 0; i < 25; i++) {
      const p = waitStreamDrain(fakeStream)
      fakeStream.emit('drain')
      await p
    }
    assert.equal(fakeStream.listenerCount('close'), 0)
    assert.equal(fakeStream.listenerCount('error'), 0)
  })
})
