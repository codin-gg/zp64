import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { sanitizeArchivePath, ArchiveError, ERR_PATH_TRAVERSAL } from '../index.js'

describe('sanitizeArchivePath', () => {
  it('normalizes backslashes, duplicate slashes, and dot segments', () => {
    assert.equal(sanitizeArchivePath('a\\b\\c.txt'), 'a/b/c.txt')
    assert.equal(sanitizeArchivePath('./nested//deep/./file.bin'), 'nested/deep/file.bin')
    assert.equal(sanitizeArchivePath('dir/sub/', { allowTrailingSlash: false }), 'dir/sub')
    assert.equal(sanitizeArchivePath('dir\\sub\\', { allowTrailingSlash: true }), 'dir/sub/')
    assert.equal(sanitizeArchivePath('unicode/🇲🇹-🚀.json'), 'unicode/🇲🇹-🚀.json')
  })

  it('rejects traversal, leading slashes, Windows drives, NUL bytes, and empty paths', () => {
    const badInputs = [
      '',
      null,
      '/etc/passwd',
      '\\Windows\\System32',
      '../secret.txt',
      'a/b/../../..',
      'a/../..',
      'C:\\Users\\admin',
      'd:/data/file.txt',
      'sub/C:bad/file.txt',
      'safe/file\0.txt',
      '.',
      './'
    ]

    for (const input of badInputs) {
      assert.throws(
        () => sanitizeArchivePath(input, { allowTrailingSlash: true }),
        (err) => err instanceof ArchiveError && err.code === ERR_PATH_TRAVERSAL,
        `expected ${String(input)} to throw ERR_PATH_TRAVERSAL`
      )
    }
  })
})
