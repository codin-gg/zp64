import { ArchiveError, ERR_CORRUPT_ARCHIVE } from './errors.js'

const encoder = new TextEncoder()

export class StreamBufferReader {
  #chunks = []
  #length = 0
  #source = null
  #iterator = null
  #done = false

  constructor (iterable) {
    this.#source = iterable
    if (iterable && typeof iterable[Symbol.asyncIterator] === 'function') {
      this.#iterator = iterable[Symbol.asyncIterator]()
    } else if (iterable && typeof iterable[Symbol.iterator] === 'function') {
      this.#iterator = iterable[Symbol.iterator]()
    } else {
      throw new TypeError('Expected an AsyncIterable or Iterable byte stream')
    }
  }

  get bufferedLength () { return this.#length }
  get eof () { return this.#done && this.#length === 0 }

  async peekChunk () {
    if (!(await this.#ensure(1))) return null
    return this.#chunks[0]
  }

  async peek (n) {
    if (n === 0) return new Uint8Array(0)
    if (!(await this.#ensure(n))) return null
    return this.#copyPrefix(n)
  }

  async readExact (n) {
    if (n === 0) return new Uint8Array(0)
    if (!(await this.#ensure(n))) {
      throw new ArchiveError(`Unexpected end of archive stream (expected ${n} bytes, got ${this.#length})`, ERR_CORRUPT_ARCHIVE)
    }
    return this.#consumePrefix(n)
  }

  async readUpTo (n) {
    if (n <= 0) return new Uint8Array(0)
    await this.#ensure(n)
    if (this.#length === 0) return new Uint8Array(0)
    return this.#consumePrefix(Math.min(n, this.#length))
  }

  async skip (n) {
    let remaining = n
    while (remaining > 0) {
      if (this.#length === 0 && !(await this.#pull())) {
        throw new ArchiveError('Unexpected end of archive stream while skipping', ERR_CORRUPT_ARCHIVE)
      }
      const head = this.#chunks[0]
      if (head.byteLength <= remaining) {
        remaining -= head.byteLength
        this.#length -= head.byteLength
        this.#chunks.shift()
      } else {
        this.#chunks[0] = head.subarray(remaining)
        this.#length -= remaining
        remaining = 0
      }
    }
  }

  async indexOfSignature (sig, { startOffset = 0, maxBytes = Infinity } = {}) {
    const needle = this.#normalizeSignature(sig)
    if (needle.byteLength === 0) return startOffset

    let scanFrom = Math.max(0, startOffset)
    while (true) {
      if (this.#length >= scanFrom + needle.byteLength) {
        const match = this.#findInBuffered(needle, scanFrom)
        if (match !== -1) return match
        scanFrom = Math.max(scanFrom, this.#length - needle.byteLength + 1)
      }
      if (this.#length >= maxBytes || this.#done) return -1
      if (!(await this.#pull())) return -1
    }
  }

  async [Symbol.asyncDispose] () {
    this.#chunks.length = 0
    this.#length = 0
    const wasDone = this.#done
    this.#done = true
    if (this.#source && typeof this.#source.destroy === 'function' && !this.#source.destroyed) {
      this.#source.destroy()
    }
    if (!wasDone && this.#iterator && typeof this.#iterator.return === 'function') {
      await this.#iterator.return().catch(() => {})
    }
  }

  #normalizeSignature (sig) {
    if (typeof sig === 'number') {
      const buf = new Uint8Array(4)
      new DataView(buf.buffer).setUint32(0, sig >>> 0, true)
      return buf
    }
    if (sig instanceof Uint8Array) return sig
    throw new TypeError('Signature must be a 32-bit integer or Uint8Array')
  }

  #toBytes (value) {
    if (value instanceof Uint8Array) return value
    if (typeof value === 'string') return encoder.encode(value)
    throw new TypeError('Stream chunk must be Uint8Array, Buffer, or string')
  }

  async #pull () {
    while (!this.#done) {
      const { value, done } = await this.#iterator.next()
      if (done) {
        this.#done = true
        return false
      }
      const bytes = this.#toBytes(value)
      if (bytes.byteLength > 0) {
        this.#chunks.push(bytes)
        this.#length += bytes.byteLength
        return true
      }
    }
    return false
  }

  async #ensure (n) {
    while (this.#length < n && !this.#done) {
      await this.#pull()
    }
    return this.#length >= n
  }

  #copyPrefix (n) {
    if (this.#chunks[0].byteLength >= n) {
      return this.#chunks[0].subarray(0, n)
    }
    const out = new Uint8Array(n)
    let copied = 0
    for (const chunk of this.#chunks) {
      const take = Math.min(chunk.byteLength, n - copied)
      out.set(chunk.subarray(0, take), copied)
      copied += take
      if (copied === n) break
    }
    return out
  }

  #consumePrefix (n) {
    const first = this.#chunks[0]
    if (first.byteLength === n) {
      this.#length -= n
      return this.#chunks.shift()
    }
    if (first.byteLength > n) {
      this.#chunks[0] = first.subarray(n)
      this.#length -= n
      return first.subarray(0, n)
    }
    const out = new Uint8Array(n)
    let copied = 0
    while (copied < n) {
      const head = this.#chunks[0]
      const take = Math.min(head.byteLength, n - copied)
      out.set(head.subarray(0, take), copied)
      copied += take
      this.#length -= take
      if (take === head.byteLength) {
        this.#chunks.shift()
      } else {
        this.#chunks[0] = head.subarray(take)
      }
    }
    return out
  }

  #byteAt (index) {
    let offset = index
    for (const chunk of this.#chunks) {
      if (offset < chunk.byteLength) return chunk[offset]
      offset -= chunk.byteLength
    }
    return -1
  }

  #matchesAt (pos, needle) {
    for (let j = 1; j < needle.byteLength; j++) {
      if (this.#byteAt(pos + j) !== needle[j]) return false
    }
    return true
  }

  #findInBuffered (needle, startOffset) {
    const limit = this.#length - needle.byteLength
    const firstByte = needle[0]
    let base = 0
    for (let i = 0; i < this.#chunks.length && base <= limit; i++) {
      const chunk = this.#chunks[i]
      const end = base + chunk.byteLength
      if (end > startOffset) {
        let local = Math.max(0, startOffset - base)
        while (local < chunk.byteLength && base + local <= limit) {
          const hit = chunk.indexOf(firstByte, local)
          if (hit === -1 || base + hit > limit) break
          if (this.#matchesAt(base + hit, needle)) return base + hit
          local = hit + 1
        }
      }
      base = end
    }
    return -1
  }
}
