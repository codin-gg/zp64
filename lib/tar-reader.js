const CHUNK_LIMIT = 65536

export class TarEntry {
  #path
  #type
  #mode
  #mtime
  #size
  #linkname
  #reader
  #remaining
  #iterating = false

  constructor ({ path, type, mode, mtime, size, linkname = '', reader }) {
    this.#path = path
    this.#type = type
    this.#mode = mode
    this.#mtime = mtime
    this.#size = BigInt(size)
    this.#linkname = linkname
    this.#reader = reader
    this.#remaining = this.#size
  }

  get path () {
    return this.#path
  }

  get type () {
    return this.#type
  }

  get mode () {
    return this.#mode
  }

  get mtime () {
    return this.#mtime
  }

  get size () {
    return Number(this.#size)
  }

  get linkname () {
    return this.#linkname
  }

  get consumed () {
    return this.#remaining === 0n
  }

  async drain () {
    while (this.#remaining > 0n) {
      const step = this.#remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(this.#remaining)
      await this.#reader.skip(step)
      this.#remaining -= BigInt(step)
    }
  }

  async * [Symbol.asyncIterator] () {
    if (this.#iterating) {
      throw new Error('TarEntry stream is already being iterated')
    }
    this.#iterating = true
    try {
      while (this.#remaining > 0n) {
        const cap = this.#remaining > BigInt(CHUNK_LIMIT) ? CHUNK_LIMIT : Number(this.#remaining)
        const step = this.#reader.bufferedLength > 0 ? Math.min(cap, this.#reader.bufferedLength) : cap
        const chunk = await this.#reader.readExact(step)
        this.#remaining -= BigInt(chunk.byteLength)
        yield chunk
      }
    } finally {
      this.#iterating = false
    }
  }

  async [Symbol.asyncDispose] () {
    await this.drain()
  }
}
