import assert from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import {
  createZipWriter,
  readZipEntries,
  createTarWriter,
  readTarEntries,
  createTarGzWriter,
  readTarGzEntries
} from '../index.js'

const TOTAL_MB = 64
const CHUNK_SIZE = 65536
const CHUNK_COUNT = (TOTAL_MB * 1024 * 1024) / CHUNK_SIZE
const TOTAL_BYTES = TOTAL_MB * 1024 * 1024

const sampleChunk = new Uint8Array(CHUNK_SIZE)
for (let i = 0; i < CHUNK_SIZE; i++) {
  sampleChunk[i] = (i * 31 + (i >>> 5)) & 0x7f
}

async function * generate64MB () {
  for (let i = 0; i < CHUNK_COUNT; i++) {
    yield sampleChunk
  }
}

async function runCase (label, fn) {
  const start = performance.now()
  const bytes = await fn()
  const elapsedMs = performance.now() - start
  assert.equal(bytes, TOTAL_BYTES)
  const mbPerSec = (TOTAL_MB / (elapsedMs / 1000)).toFixed(1)
  console.log(`${label.padEnd(44)} ${elapsedMs.toFixed(1).padStart(7)} ms   ${mbPerSec.padStart(8)} MB/s`)
}

console.log(`zp64 Streaming Throughput Benchmark (${TOTAL_MB} MB payload, 64 KB chunks)\n`)

await runCase('ZipWriter (store) -> readZipEntries', async () => {
  const writer = createZipWriter()
  const writeDone = (async () => {
    await writer.add('payload.bin', generate64MB(), { store: true })
    await writer.finalize()
  })()
  let read = 0
  for await (const entry of readZipEntries(writer)) {
    for await (const chunk of entry) read += chunk.byteLength
  }
  await writeDone
  return read
})

await runCase('ZipWriter (deflate L1) -> readZipEntries', async () => {
  const writer = createZipWriter({ level: 1 })
  const writeDone = (async () => {
    await writer.add('payload.bin', generate64MB(), { level: 1 })
    await writer.finalize()
  })()
  let read = 0
  for await (const entry of readZipEntries(writer)) {
    for await (const chunk of entry) read += chunk.byteLength
  }
  await writeDone
  return read
})

await runCase('TarWriter -> readTarEntries', async () => {
  const writer = createTarWriter()
  const writeDone = (async () => {
    await writer.add('payload.bin', generate64MB(), { size: TOTAL_BYTES })
    await writer.finalize()
  })()
  let read = 0
  for await (const entry of readTarEntries(writer)) {
    for await (const chunk of entry) read += chunk.byteLength
  }
  await writeDone
  return read
})

await runCase('TarGzWriter (L1) -> readTarGzEntries', async () => {
  const writer = createTarGzWriter({ level: 1 })
  const writeDone = (async () => {
    await writer.add('payload.bin', generate64MB(), { size: TOTAL_BYTES })
    await writer.finalize()
  })()
  let read = 0
  for await (const entry of readTarGzEntries(writer)) {
    for await (const chunk of entry) read += chunk.byteLength
  }
  await writeDone
  return read
})
