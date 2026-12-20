export const ERR_PATH_TRAVERSAL = 'ERR_PATH_TRAVERSAL'
export const ERR_CORRUPT_ARCHIVE = 'ERR_CORRUPT_ARCHIVE'
export const ERR_UNSUPPORTED_METHOD = 'ERR_UNSUPPORTED_METHOD'
export const ERR_FINALIZED = 'ERR_FINALIZED'
export const ERR_LIMIT_EXCEEDED = 'ERR_LIMIT_EXCEEDED'

export class ArchiveError extends Error {
  constructor (message, code = message, options) {
    super(message, options)
    this.name = 'ArchiveError'
    this.code = code
  }
}
