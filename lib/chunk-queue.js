export class ChunkQueue {
  #items = []
  #itemHead = 0
  #waiters = []
  #waiterHead = 0
  #closed = false
  #error = null

  get closed () {
    return this.#closed
  }

  push (chunk) {
    if (this.#closed) return
    if (this.#waiterHead < this.#waiters.length) {
      this.#popWaiter().resolve({ value: chunk, done: false })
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
    if (this.#itemHead < this.#items.length) {
      return { value: this.#popItem(), done: false }
    }
    if (this.#error !== null) throw this.#error
    if (this.#closed) return { value: undefined, done: true }
    const waiter = Promise.withResolvers()
    this.#waiters.push(waiter)
    return waiter.promise
  }

  [Symbol.asyncIterator] () {
    return this
  }

  async [Symbol.asyncDispose] () {
    this.#items.length = 0
    this.#itemHead = 0
    this.close()
  }

  #popItem () {
    const val = this.#items[this.#itemHead]
    this.#items[this.#itemHead++] = undefined
    if (this.#itemHead === this.#items.length) {
      this.#items.length = 0
      this.#itemHead = 0
    } else if (this.#itemHead >= 64 && this.#itemHead * 2 >= this.#items.length) {
      this.#items = this.#items.slice(this.#itemHead)
      this.#itemHead = 0
    }
    return val
  }

  #popWaiter () {
    const w = this.#waiters[this.#waiterHead]
    this.#waiters[this.#waiterHead++] = undefined
    if (this.#waiterHead === this.#waiters.length) {
      this.#waiters.length = 0
      this.#waiterHead = 0
    }
    return w
  }

  #resolveWaiters () {
    while (this.#waiterHead < this.#waiters.length) {
      this.#popWaiter().resolve({ value: undefined, done: true })
    }
  }

  #rejectWaiters (err) {
    while (this.#waiterHead < this.#waiters.length) {
      this.#popWaiter().reject(err)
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
    const onDone = () => { cleanup(); resolve() }
    const onErr = (err) => { cleanup(); reject(err) }
    const cleanup = () => {
      stream.off('drain', onDone)
      stream.off('close', onDone)
      stream.off('error', onErr)
    }
    stream.on('drain', onDone)
    stream.on('close', onDone)
    stream.on('error', onErr)
  })
}
