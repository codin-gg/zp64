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
