import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { readTarEntries } from '../index.js'
import {
  TYPE_FILE,
  TYPE_PAX,
  TYPE_PAX_GLOBAL,
  encodeUstarHeader,
  encodePaxRecords,
  decodePaxRecords
} from '../lib/tar-headers.js'

function pad512 (bytes) {
  const rem = bytes.byteLength % 512
  if (rem === 0) return bytes
  const out = new Uint8Array(bytes.byteLength + (512 - rem))
  out.set(bytes, 0)
  return out
}

describe('TAR Adversarial Audit: PAX UTF-8 Boundaries & GNU LongLink', () => {
  it('handles PAX 9->11, 99->101, 999->1001 UTF-8 digit rollovers with 4-byte emoji and PAX empty-value unset', async () => {
    // Test exact suffix byte lengths crossing 1->2 digits (8->9), 2->3 digits (97->98), 3->4 digits (996->997)
    const cases = [
      { suffixBytes: 8, expectedTotal: 9 },
      { suffixBytes: 9, expectedTotal: 11 },
      { suffixBytes: 97, expectedTotal: 99 },
      { suffixBytes: 98, expectedTotal: 101 },
      { suffixBytes: 996, expectedTotal: 999 },
      { suffixBytes: 997, expectedTotal: 1001 }
    ]

    for (const { suffixBytes, expectedTotal } of cases) {
      const valBytes = suffixBytes - 4 // subtract " k=" (3) and "\n" (1)
      const flags = Math.floor(valBytes / 8) // '🇲🇹' is 8 UTF-8 bytes (4 UTF-16 code units)
      const rem = valBytes % 8
      const val = '🇲🇹'.repeat(flags) + (rem >= 4 ? '🚀' + 'a'.repeat(rem - 4) : 'a'.repeat(rem))
      assert.equal(Buffer.byteLength(val, 'utf8'), valBytes)

      const encoded = encodePaxRecords({ k: val })
      assert.equal(encoded.byteLength, expectedTotal)
      assert.equal(Buffer.from(encoded).toString('utf8'), `${expectedTotal} k=${val}\n`)
      assert.equal(decodePaxRecords(encoded).k, val)
    }

    // Also verify parser decodes valid non-minimal fixed-point 10, 100, and 1000-byte UTF-8 PAX records
    for (const total of [10, 100, 1000]) {
      const digits = String(total).length
      const valBytes = total - digits - 4
      const val = '🚀' + 'x'.repeat(valBytes - 4)
      const raw = Buffer.from(`${total} k=${val}\n`, 'utf8')
      assert.equal(raw.byteLength, total)
      assert.equal(decodePaxRecords(raw).k, val)
    }

    // POSIX PAX empty-value attribute deletion ("8 mtime=\n" & "7 size=\n" unset global PAX override)
    const ustarDate = new Date('2026-12-20T12:00:00Z')
    const gPax = encodePaxRecords({ mtime: '1600000000', size: '999' })
    const xPax = encodePaxRecords({ mtime: '', size: '' })
    const tarBuf = Buffer.concat([
      encodeUstarHeader({ path: 'PaxG', size: BigInt(gPax.byteLength), typeflag: TYPE_PAX_GLOBAL }),
      pad512(gPax),
      encodeUstarHeader({ path: 'PaxX', size: BigInt(xPax.byteLength), typeflag: TYPE_PAX }),
      pad512(xPax),
      encodeUstarHeader({ path: 'clean.txt', size: 2n, mtime: ustarDate, typeflag: TYPE_FILE }),
      pad512(Buffer.from('ok')),
      new Uint8Array(1024)
    ])

    const entries = []
    for await (const e of readTarEntries(Readable.from([tarBuf]))) {
      entries.push({ path: e.path, size: e.size, mtime: e.mtime.toISOString() })
    }
    assert.deepEqual(entries, [{ path: 'clean.txt', size: 2, mtime: '2026-12-20T12:00:00.000Z' }])
  })
})
