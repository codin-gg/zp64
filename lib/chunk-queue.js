export class ChunkQueue {
  #items = []
  #waiters = []
  #closed = false
  #error = null

  get closed () {
    return this.#closed
  }

  push (chunk) {
    if (this.#closed) return
    if (this.#waiters.length > 0) {
      this.#waiters.shift().resolve({ value: chunk, done: false })
      return
    }
    this.#items.push(chunk)
  }

  close () {
    if (this.#closed) return
    this.#closed = true
    this.#resolveWaiters()
  }

  fail (err) {
    if (this.#closed) return
    this.#error = err
    this.#closed = true
    this.#rejectWaiters(err)
  }

  async next () {
    if (this.#items.length > 0) {
      return { value: this.#items.shift(), done: false }
    }
    if (this.#error !== null) {
      throw this.#error
    }
    if (this.#closed) {
      return { value: undefined, done: true }
    }
    const waiter = Promise.withResolvers()
    this.#waiters.push(waiter)
    return waiter.promise
  }

  [Symbol.asyncIterator] () {
    return this
  }

  async [Symbol.asyncDispose] () {
    this.#items.length = 0
    this.close()
  }

  #resolveWaiters () {
    while (this.#waiters.length > 0) {
      this.#waiters.shift().resolve({ value: undefined, done: true })
    }
  }

  #rejectWaiters (err) {
    while (this.#waiters.length > 0) {
      this.#waiters.shift().reject(err)
    }
  }
}

const encoder = new TextEncoder()

export async function * normalizeSource (source) {
  if (typeof source === 'string') {
    const bytes = encoder.encode(source)
    if (bytes.byteLength > 0) yield bytes
    return
  }
  if (source instanceof Uint8Array) {
    if (source.byteLength > 0) yield source
    return
  }
  if (source && (typeof source[Symbol.asyncIterator] === 'function' || typeof source[Symbol.iterator] === 'function')) {
    for await (const piece of source) {
      const bytes = typeof piece === 'string' ? encoder.encode(piece) : piece
      if (!(bytes instanceof Uint8Array)) {
        throw new TypeError('Entry stream chunks must be Uint8Array, Buffer, or string')
      }
      if (bytes.byteLength > 0) yield bytes
    }
    return
  }
  throw new TypeError('Entry source must be string, Uint8Array, Buffer, or Iterable/AsyncIterable')
}

export function waitStreamDrain (stream) {
  return new Promise((resolve, reject) => {
    stream.once('drain', resolve)
    stream.once('close', resolve)
    stream.once('error', reject)
  })
}
