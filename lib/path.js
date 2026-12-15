import { ArchiveError, ERR_PATH_TRAVERSAL } from './errors.js'

const DRIVE_RE = /^[a-zA-Z]:/

export function sanitizeArchivePath (p, { allowTrailingSlash = false } = {}) {
  if (typeof p !== 'string' || p.length === 0) {
    throw new ArchiveError('Archive path must be a non-empty string', ERR_PATH_TRAVERSAL)
  }
  if (p.includes('\0')) {
    throw new ArchiveError('Archive path must not contain NUL bytes', ERR_PATH_TRAVERSAL)
  }

  const normalized = p.replaceAll('\\', '/')
  if (normalized.startsWith('/')) {
    throw new ArchiveError('Absolute archive paths are forbidden', ERR_PATH_TRAVERSAL)
  }
  if (DRIVE_RE.test(normalized)) {
    throw new ArchiveError('Windows drive letters are forbidden in archive paths', ERR_PATH_TRAVERSAL)
  }

  const hasTrailing = normalized.endsWith('/')
  const segments = []
  for (const part of normalized.split('/')) {
    if (part === '..') {
      throw new ArchiveError('Parent directory traversal is forbidden in archive paths', ERR_PATH_TRAVERSAL)
    }
    if (part === '' || part === '.') continue
    if (DRIVE_RE.test(part)) {
      throw new ArchiveError('Drive-prefixed segment is forbidden in archive paths', ERR_PATH_TRAVERSAL)
    }
    segments.push(part)
  }

  if (segments.length === 0) {
    throw new ArchiveError('Archive path resolves to root', ERR_PATH_TRAVERSAL)
  }

  const joined = segments.join('/')
  return allowTrailingSlash && hasTrailing ? `${joined}/` : joined
}
