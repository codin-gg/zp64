export class ZipEntry {
  #path
  #type
  #mode
  #mtime
  #sourceFactory
  #started = false
  #done = false

  constructor ({ path, type, mode, mtime, sourceFactory }) {
    this.#path = path
    this.#type = type
    this.#mode = mode
    this.#mtime = mtime
    this.#sourceFactory = sourceFactory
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

  get consumed () {
    return this.#done
  }

  async drain () {
    if (this.#done) return
    for await (const _chunk of this) {
      // discard unread payload bytes to advance underlying archive stream
    }
  }

  async * [Symbol.asyncIterator] () {
    if (this.#done) return
    if (this.#started) {
      throw new Error('ZipEntry stream has already been iterated')
    }
    this.#started = true
    try {
      yield * this.#sourceFactory()
    } finally {
      this.#done = true
    }
  }

  async [Symbol.asyncDispose] () {
    if (!this.#done && !this.#started) {
      await this.drain()
    }
    this.#done = true
  }
}
