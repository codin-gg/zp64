# zp64
[![ci](https://img.shields.io/github/actions/workflow/status/codin-gg/zp64/ci.yml?style=flat-square&label=ci)](https://github.com/codin-gg/zp64/actions/workflows/ci.yml)
[![cd](https://img.shields.io/github/actions/workflow/status/codin-gg/zp64/cd.yml?style=flat-square&label=cd)](https://github.com/codin-gg/zp64/actions/workflows/cd.yml)
[![dependencies](https://img.shields.io/badge/dependencies-0-blue.svg?style=flat-square&colorB=44CC11)](package.json)
[![linter](https://img.shields.io/badge/style-neostandard-brightgreen.svg?style=flat-square)](https://github.com/neostandard/neostandard)
[![coverage](https://img.shields.io/coverallsCoverage/github/codin-gg/zp64?branch=main&style=flat-square)](https://coveralls.io/github/codin-gg/zp64?branch=main)
[![node](https://img.shields.io/badge/node-24%2B-blue.svg?style=flat-square)](https://nodejs.org/docs/latest-v24.x/api)
[![version](https://img.shields.io/npm/v/zp64.svg?style=flat-square&colorB=007EC6)](https://www.npmjs.com/package/zp64)
[![license](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square&colorB=007EC6)](https://spdx.org/licenses/MIT)

Zero-dependency, pure ES2026 streaming **ZIP64** and **POSIX PAX / GNU TAR & TAR.GZ** reader and writer for Node.js (`>=24`).

```sh
npm install zp64
```

## Features

- **Zero runtime dependencies**: Built exclusively on Node.js core (`node:zlib`, `node:stream`) and standard Web/JS APIs (`BigInt`, `DataView`, `Uint8Array`, `TextEncoder`, `TextDecoder`, `Promise.withResolvers`, `Symbol.asyncDispose`).
- **Single-pass streaming ZIP64**:
  - Writes UTF-8 (`0x0800`) + Bit-3 (`0x0008`) streamed entries with 24-byte ZIP64 Data Descriptors (`0x08074b50`), Extended Timestamps (`0x5455`), Unix modes, and full ZIP64 EOCD records (`0x06064b50` + `0x07064b50` + `0x06054b50`).
  - Reads upfront-sized Local File Header archives, standard 12/16-byte 32-bit Bit-3 streams (Java / Go / Info-ZIP), and 20/24-byte ZIP64 Bit-3 streams with `inflate.bytesWritten` framing, nested-archive collision resistance, and CRC32 verification.
- **POSIX `ustar` + PAX (`0x78` / `0x67`) + GNU `@LongLink` (`'L'` / `'K'`) TAR & `.tar.gz`**:
  - Supports arbitrary-length UTF-8 paths (`>100` chars), long symlink and hardlink targets, `>8 GiB` base-256 / PAX sizes, sub-second timestamps, 512-byte block alignment, and streaming gzip/gunzip pipelines.
- **Adversarial Security Hardening**:
  - Blocks Zip-Slip, Tar-Slip, and Hardlink-Slip (`..`, leading `/`, Windows drives `C:`, NUL bytes) with `ArchiveError('...', 'ERR_PATH_TRAVERSAL')`.
  - Built-in zip-bomb / tar-bomb limits (`maxEntries`, `maxUncompressedBytes`) throwing `ArchiveError('...', 'ERR_LIMIT_EXCEEDED')`.
- **Explicit Resource Management**: Implements `[Symbol.asyncDispose]` (`await using`) across writers, readers, entries, and internal queues with deterministic native `Zlib` handle teardown.

## Usage

### Streaming ZIP64 Writer & Reader

```js
import { createWriteStream, createReadStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { createZipWriter, readZipEntries } from 'zp64'

const writer = createZipWriter({ level: 6 })
const done = pipeline(writer, createWriteStream('bundle.zip'))

await writer.add('hello.txt', 'Ciao da Sliema 🇲🇹')
await writer.addDirectory('bin/')
await writer.add('bin/run.sh', '#!/bin/sh\necho ok\n', { mode: 0o755 })
await writer.add('raw.bin', new Uint8Array([1, 2, 3, 4]), { store: true })
await writer.finalize()
await done

for await (const entry of readZipEntries(createReadStream('bundle.zip'), {
  maxEntries: 1000,
  maxUncompressedBytes: 64 * 1024 * 1024
})) {
  if (entry.type === 'file') {
    const chunks = []
    for await (const chunk of entry) chunks.push(chunk)
    console.log(entry.path, Buffer.concat(chunks).byteLength)
  }
}
```

### Streaming PAX TAR & TAR.GZ Writer & Reader

```js
import { createWriteStream, createReadStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { createTarGzWriter, readTarGzEntries } from 'zp64'

const tgz = createTarGzWriter({ level: 6 })
const done = pipeline(tgz, createWriteStream('release.tar.gz'))

await tgz.add('packages/core/unicode-🚀.json', '{"ok":true}', { mode: 0o644 })
await tgz.addDirectory('bin/')
await tgz.addSymlink('bin/current', '../packages/core/unicode-🚀.json')
await tgz.finalize()
await done

for await (const entry of readTarGzEntries(createReadStream('release.tar.gz'), {
  maxEntries: 1000,
  maxUncompressedBytes: 64 * 1024 * 1024
})) {
  console.log(entry.type, entry.path, entry.linkname)
}
```

## Public API

- `createZipWriter(opts)` / `ZipWriter` (`add`, `addDirectory`, `finalize`, `[Symbol.asyncDispose]`)
- `readZipEntries(asyncIterable, { maxEntries, maxUncompressedBytes, signal })` / `ZipEntry` (`path`, `type`, `mode`, `mtime`, `[Symbol.asyncIterator]`, `[Symbol.asyncDispose]`)
- `createTarWriter(opts)` / `createTarGzWriter(zlibOpts)` / `TarWriter` (`add`, `addDirectory`, `addSymlink`, `finalize`, `[Symbol.asyncDispose]`)
- `readTarEntries(asyncIterable, { maxEntries, maxUncompressedBytes, includeAppleDouble })` / `readTarGzEntries(asyncIterable, opts)` / `TarEntry` (`path`, `type`, `mode`, `mtime`, `size`, `linkname`, `[Symbol.asyncIterator]`, `[Symbol.asyncDispose]`)
- `sanitizeArchivePath(path, { allowTrailingSlash })`
- `StreamBufferReader`, `ChunkQueue`
- `ArchiveError` (`ERR_PATH_TRAVERSAL`, `ERR_CORRUPT_ARCHIVE`, `ERR_UNSUPPORTED_METHOD`, `ERR_FINALIZED`, `ERR_LIMIT_EXCEEDED`)

## License

MIT © Ivo von Putzer Reibegg <ivo.putzer@gmail.com>
