import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import {
  ArchiveError,
  ERR_PATH_TRAVERSAL,
  ERR_CORRUPT_ARCHIVE,
  ERR_UNSUPPORTED_METHOD,
  ERR_FINALIZED
} from '../index.js'

describe('ArchiveError', () => {
  it('constructs typed Error subclasses with code and cause', () => {
    const cause = new Error('underlying')
    const err = new ArchiveError('bad archive', ERR_CORRUPT_ARCHIVE, { cause })
    assert.ok(err instanceof Error)
    assert.ok(err instanceof ArchiveError)
    assert.equal(err.name, 'ArchiveError')
    assert.equal(err.message, 'bad archive')
    assert.equal(err.code, 'ERR_CORRUPT_ARCHIVE')
    assert.equal(err.cause, cause)
  })

  it('exports all standard archive error codes', () => {
    assert.equal(ERR_PATH_TRAVERSAL, 'ERR_PATH_TRAVERSAL')
    assert.equal(ERR_CORRUPT_ARCHIVE, 'ERR_CORRUPT_ARCHIVE')
    assert.equal(ERR_UNSUPPORTED_METHOD, 'ERR_UNSUPPORTED_METHOD')
    assert.equal(ERR_FINALIZED, 'ERR_FINALIZED')
  })
})
