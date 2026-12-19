# zp64

Zero-dependency, pure ES2026 streaming **ZIP64** and **POSIX PAX TAR / TAR.GZ** reader and writer for Node.js (`>=22`).

## Features

- **Zero runtime dependencies**: Built exclusively on Node.js core (`node:zlib`, `node:stream`) and standard Web/JS APIs (`BigInt`, `DataView`, `Uint8Array`, `TextEncoder`, `TextDecoder`, `Promise.withResolvers`, `Symbol.asyncDispose`).
- **Single-pass streaming ZIP64**:
  - Writes UTF-8 (`0x0800`) + Bit-3 (`0x0008`) streamed entries with 24-byte ZIP64 Data Descriptors (`0x08074b50`), Extended Timestamps (`0x5455`), Unix modes, and full ZIP64 EOCD records (`0x06064b50` + `0x07064b50` + `0x06054b50`).
  - Reads both upfront-sized Local File Header archives (Info-ZIP `zip`) and Bit-3 Data Descriptor / ZIP64 streams with zero signature false-positives via `inflate.bytesWritten` framing and CRC32 verification.
- **POSIX `ustar` + PAX (`0x78`) TAR & `.tar.gz` streaming**:
  - Supports arbitrary-length UTF-8 paths (`>100` chars), long symlink targets, `>8 GiB` base-256 / PAX sizes, sub-second timestamps, 512-byte block alignment, and streaming gzip/gunzip pipelines.
- **Zip-Slip & Tar-Slip hardened**: Rejects parent directory traversal (`..`), absolute paths, Windows drive prefixes (`C:`), and NUL bytes with typed `ArchiveError('...', 'ERR_PATH_TRAVERSAL')`.
- **Explicit Resource Management**: Implements `[Symbol.asyncDispose]` (`await using`) across writers, readers, entries, and internal queues.

## Usage

### Streaming ZIP64 Writer & Reader

```js
import { createWriteStream, createReadStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'
import { createZipWriter, readZipEntries } from 'zp64'

// Write a streaming ZIP64 archive
const writer = createZipWriter({ level: 6 })
const done = pipeline(writer, createWriteStream('bundle.zip'))

await writer.add('hello.txt', 'Ciao da Sliema 🇲🇹')
await writer.addDirectory('bin/')
await writer.add('bin/run.sh', '#!/bin/sh\necho ok\n', { mode: 0o755 })
await writer.add('raw.bin', new Uint8Array([1, 2, 3, 4]), { store: true })
await writer.finalize()
await done

// Stream and verify entries back
for await (const entry of readZipEntries(createReadStream('bundle.zip'))) {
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

for await (const entry of readTarGzEntries(createReadStream('release.tar.gz'))) {
  console.log(entry.type, entry.path, entry.linkname)
}
```

## Public API

- `createZipWriter(opts)` / `ZipWriter` (`add`, `addDirectory`, `finalize`, `[Symbol.asyncDispose]`)
- `readZipEntries(asyncIterable, opts)` / `ZipEntry` (`path`, `type`, `mode`, `mtime`, `[Symbol.asyncIterator]`, `[Symbol.asyncDispose]`)
- `createTarWriter(opts)` / `createTarGzWriter(zlibOpts)` / `TarWriter` (`add`, `addDirectory`, `addSymlink`, `finalize`, `[Symbol.asyncDispose]`)
- `readTarEntries(asyncIterable, opts)` / `readTarGzEntries(asyncIterable, opts)` / `TarEntry` (`path`, `type`, `mode`, `mtime`, `size`, `linkname`, `[Symbol.asyncIterator]`, `[Symbol.asyncDispose]`)
- `sanitizeArchivePath(path, { allowTrailingSlash })`
- `StreamBufferReader`, `ChunkQueue`
- `ArchiveError` (`ERR_PATH_TRAVERSAL`, `ERR_CORRUPT_ARCHIVE`, `ERR_UNSUPPORTED_METHOD`, `ERR_FINALIZED`)

## License

MIT © Ivo von Putzer Reibegg <ivo.putzer@gmail.com>
