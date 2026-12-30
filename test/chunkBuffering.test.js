const test = require('ava')

const csv = require('..')

function parseChunks (chunks, opts) {
  return new Promise((resolve, reject) => {
    const parser = csv(opts)
    const rows = []

    parser.on('data', (row) => {
      rows.push(row)
    })
    parser.on('error', reject)
    parser.on('end', () => {
      resolve(rows)
    })

    for (const chunk of chunks) {
      parser.write(chunk)
    }
    parser.end()
  })
}

function splitBuffer (buf, chunkSize) {
  const chunks = []
  for (let i = 0; i < buf.length; i += chunkSize) {
    chunks.push(Buffer.from(buf.slice(i, i + chunkSize)))
  }
  return chunks
}

function measureConcatStats (fn) {
  const origConcat = Buffer.concat
  let calls = 0
  let totalBytesCopied = 0

  Buffer.concat = function (...args) {
    const [list, totalLength] = args
    calls++
    if (typeof totalLength === 'number') {
      totalBytesCopied += totalLength
    } else {
      for (const buf of list) {
        totalBytesCopied += buf.length
      }
    }
    return origConcat.apply(this, args)
  }

  return Promise.resolve()
    .then(fn)
    .then((result) => {
      Buffer.concat = origConcat
      return { result, calls, totalBytesCopied }
    })
    .catch((err) => {
      Buffer.concat = origConcat
      throw err
    })
}

test.serial('linear-time buffering for unterminated quoted field across many small chunks (#260)', async (t) => {
  const totalBytes = 4 * 1024 * 1024
  const chunkSize = 4096
  const payloadChunk = Buffer.alloc(chunkSize, 0x61) // 'a'
  const chunks = [Buffer.from('a\n'), Buffer.from('"')]
  for (let remaining = totalBytes; remaining > 0; remaining -= chunkSize) {
    chunks.push(remaining >= chunkSize ? payloadChunk : payloadChunk.slice(0, remaining))
  }

  const start = process.hrtime.bigint()
  const { result: rows, calls, totalBytesCopied } = await measureConcatStats(() => parseChunks(chunks))
  const elapsedMs = Number(process.hrtime.bigint() - start) / 1e6

  t.is(rows.length, 1)
  t.is(rows[0].a.length, totalBytes + 1) // leading '"' preserved for unterminated quoted cell
  t.is(rows[0].a[0], '"')
  t.true(calls <= 2, `expected O(1) Buffer.concat calls, got ${calls}`)
  t.true(totalBytesCopied <= totalBytes + 1024, `expected O(N) copied bytes, got ${totalBytesCopied}`)
  t.true(elapsedMs < 1500, `expected linear-time completion, took ${elapsedMs.toFixed(1)}ms`)
})

test.serial('linear-time buffering for complete quoted field and long unquoted line across small chunks (#260)', async (t) => {
  const totalBytes = 4 * 1024 * 1024
  const chunkSize = 4096
  const payloadChunk = Buffer.alloc(chunkSize, 0x62) // 'b'

  // Complete quoted field
  const quotedChunks = [Buffer.from('col\n'), Buffer.from('"')]
  for (let remaining = totalBytes; remaining > 0; remaining -= chunkSize) {
    quotedChunks.push(remaining >= chunkSize ? payloadChunk : payloadChunk.slice(0, remaining))
  }
  quotedChunks.push(Buffer.from('"\n'))

  const quotedStats = await measureConcatStats(() => parseChunks(quotedChunks))
  t.is(quotedStats.result.length, 1)
  t.is(quotedStats.result[0].col.length, totalBytes)
  t.true(quotedStats.calls <= 2, `expected O(1) Buffer.concat calls for quoted row, got ${quotedStats.calls}`)
  t.true(quotedStats.totalBytesCopied <= totalBytes + 1024, `expected O(N) copied bytes for quoted row, got ${quotedStats.totalBytesCopied}`)

  // Long unquoted line
  const unquotedChunks = [Buffer.from('col\n')]
  for (let remaining = totalBytes; remaining > 0; remaining -= chunkSize) {
    unquotedChunks.push(remaining >= chunkSize ? payloadChunk : payloadChunk.slice(0, remaining))
  }
  unquotedChunks.push(Buffer.from('\n'))

  const unquotedStats = await measureConcatStats(() => parseChunks(unquotedChunks))
  t.is(unquotedStats.result.length, 1)
  t.is(unquotedStats.result[0].col.length, totalBytes)
  t.true(unquotedStats.calls <= 2, `expected O(1) Buffer.concat calls for unquoted row, got ${unquotedStats.calls}`)
  t.true(unquotedStats.totalBytesCopied <= totalBytes + 1024, `expected O(N) copied bytes for unquoted row, got ${unquotedStats.totalBytesCopied}`)
})

test.serial('linear-time buffering for long comment lines and skipped lines', async (t) => {
  const totalBytes = 2 * 1024 * 1024
  const chunkSize = 4096
  const payloadChunk = Buffer.alloc(chunkSize, 0x63) // 'c'

  // Long comment line
  const commentChunks = [Buffer.from('# ')]
  for (let remaining = totalBytes; remaining > 0; remaining -= chunkSize) {
    commentChunks.push(remaining >= chunkSize ? payloadChunk : payloadChunk.slice(0, remaining))
  }
  commentChunks.push(Buffer.from('\na,b\n1,2\n'))

  const commentStats = await measureConcatStats(() => parseChunks(commentChunks, { skipComments: true }))
  t.deepEqual(commentStats.result, [{ a: '1', b: '2' }])
  t.true(commentStats.calls <= 2, `expected O(1) Buffer.concat calls for comment line, got ${commentStats.calls}`)
  t.true(commentStats.totalBytesCopied <= totalBytes + 1024)

  // Long skipped line
  const skipChunks = []
  for (let remaining = totalBytes; remaining > 0; remaining -= chunkSize) {
    skipChunks.push(remaining >= chunkSize ? payloadChunk : payloadChunk.slice(0, remaining))
  }
  skipChunks.push(Buffer.from('\na,b\n3,4\n'))

  const skipStats = await measureConcatStats(() => parseChunks(skipChunks, { skipLines: 1 }))
  t.deepEqual(skipStats.result, [{ a: '3', b: '4' }])
  t.true(skipStats.calls <= 2, `expected O(1) Buffer.concat calls for skipped line, got ${skipStats.calls}`)
  t.true(skipStats.totalBytesCopied <= totalBytes + 1024)
})

test.serial('maxRowBytes enforced immediately mid-stream across small chunks', async (t) => {
  const { calls, result } = await measureConcatStats(() => new Promise((resolve) => {
    const parser = csv({ maxRowBytes: 100 })
    let chunksWritten = 0
    let done = false

    const finish = (error) => {
      if (done) return
      done = true
      resolve({ error, chunksWritten })
    }

    parser.on('error', finish)

    const writeNext = () => {
      if (done) return
      if (chunksWritten >= 50) {
        return finish(null)
      }
      chunksWritten++
      parser.write(Buffer.alloc(10, 0x61), (err) => {
        if (err) return finish(err)
        writeNext()
      })
    }

    parser.write(Buffer.from('a\n'), (err) => {
      if (err) return finish(err)
      parser.write(Buffer.from('"'), (err2) => {
        if (err2) return finish(err2)
        writeNext()
      })
    })
  }))

  t.truthy(result.error)
  t.is(result.error.message, 'Row exceeds the maximum size')
  t.is(result.chunksWritten, 10, 'fails immediately on the chunk that exceeds maxRowBytes')
  t.is(calls, 0, 'does not call Buffer.concat before rejecting oversized row')
})

test('multi-byte UTF-8 characters split across 1-byte and arbitrary chunk boundaries', async (t) => {
  const input = Buffer.from('\uFEFFa,b\n"this ʤ is 中 multibyte 😀",plain 😀\nsecond,ʤ中😀\n', 'utf8')
  const expected = await parseChunks([Buffer.from(input)])

  for (const chunkSize of [1, 2, 3, 5, 7]) {
    const actual = await parseChunks(splitBuffer(input, chunkSize))
    t.deepEqual(actual, expected, `chunkSize=${chunkSize} matches single-chunk output`)
  }
})

test('escaped quotes "" and \\" split across chunk boundaries', async (t) => {
  // Default double-quote escaping ""
  const dqInput = Buffer.from('a,b\n"hello ""world""","line1\n""quoted""\nline3"\n"""",""\n', 'utf8')
  const dqExpected = [
    { a: 'hello "world"', b: 'line1\n"quoted"\nline3' },
    { a: '"', b: '' }
  ]

  for (const chunkSize of [1, 2, 3, 4, 7]) {
    const actual = await parseChunks(splitBuffer(dqInput, chunkSize))
    t.deepEqual(actual, dqExpected, `double-quote chunkSize=${chunkSize}`)
  }

  // Explicitly split right between the two quotes of ""
  const dqManual = await parseChunks([
    Buffer.from('a,b\n"hello "'),
    Buffer.from('"world""'),
    Buffer.from('",ok\n')
  ])
  t.deepEqual(dqManual, [{ a: 'hello "world"', b: 'ok' }])

  // Backslash escaping \"
  const bsInput = Buffer.from('a,b\n"hello \\"world\\"","line1\n\\"quoted\\"\nline3"\n"\\"\\"",ok\n', 'utf8')
  const bsExpected = [
    { a: 'hello "world"', b: 'line1\n"quoted"\nline3' },
    { a: '""', b: 'ok' }
  ]

  for (const chunkSize of [1, 2, 3, 4, 7]) {
    const actual = await parseChunks(splitBuffer(bsInput, chunkSize), { escape: '\\' })
    t.deepEqual(actual, bsExpected, `backslash escape chunkSize=${chunkSize}`)
  }

  // Explicitly split right between \ and "
  const bsManual = await parseChunks([
    Buffer.from('a,b\n"hello \\'),
    Buffer.from('"world",1\n"row2",2\n')
  ], { escape: '\\' })
  t.deepEqual(bsManual, [
    { a: 'hello "world', b: '1' },
    { a: 'row2', b: '2' }
  ])
})

test('CRLF and CR-only line endings split across chunk boundaries', async (t) => {
  // CRLF split on header line AND data lines
  const crlfChunks = [
    Buffer.from('a,b\r'),
    Buffer.from('\n1,2\r'),
    Buffer.from('\n3,4\r'),
    Buffer.from('\n')
  ]
  const crlfRows = await parseChunks(crlfChunks, { outputByteOffset: true })
  t.deepEqual(crlfRows, [
    { row: { a: '1', b: '2' }, byteOffset: 5 },
    { row: { a: '3', b: '4' }, byteOffset: 10 }
  ])

  // CRLF split across 1-byte chunks
  const crlfInput = Buffer.from('a,b\r\n"hello\r\nworld",2\r\n3,4\r\n')
  const crlfExpected = await parseChunks([Buffer.from(crlfInput)], { outputByteOffset: true })
  const crlfOneByte = await parseChunks(splitBuffer(crlfInput, 1), { outputByteOffset: true })
  t.deepEqual(crlfOneByte, crlfExpected)

  // CR-only split right after \r on header line
  const crOnlyChunks = [
    Buffer.from('a,b\r'),
    Buffer.from('1,2\r'),
    Buffer.from('3,4\r')
  ]
  const crOnlyRows = await parseChunks(crOnlyChunks, { outputByteOffset: true })
  t.deepEqual(crOnlyRows, [
    { row: { a: '1', b: '2' }, byteOffset: 4 },
    { row: { a: '3', b: '4' }, byteOffset: 8 }
  ])
})

test('byteOffset accuracy across multi-chunk rows, EOF flush, skipComments, and skipLines', async (t) => {
  const input = Buffer.from('# comment line\na,b\n"multi\nline",2\nthis ʤ,3\ntrailing,eof', 'utf8')
  const expected = await parseChunks([Buffer.from(input)], { outputByteOffset: true, skipComments: true })

  for (const chunkSize of [1, 2, 5, 11]) {
    const actual = await parseChunks(splitBuffer(input, chunkSize), { outputByteOffset: true, skipComments: true })
    t.deepEqual(actual, expected, `byteOffset skipComments chunkSize=${chunkSize}`)
  }

  const skipInput = Buffer.from('junk1\njunk2\na,b\n1,2\n3,4', 'utf8')
  const skipExpected = await parseChunks([Buffer.from(skipInput)], { outputByteOffset: true, skipLines: 2 })
  for (const chunkSize of [1, 3, 7]) {
    const actual = await parseChunks(splitBuffer(skipInput, chunkSize), { outputByteOffset: true, skipLines: 2 })
    t.deepEqual(actual, skipExpected, `byteOffset skipLines chunkSize=${chunkSize}`)
  }
})

test('unterminated quoted field flushed at EOF and destroy() releases buffered chunks', async (t) => {
  const unterminated = await parseChunks([
    Buffer.from('a,b\n'),
    Buffer.from('"unterminated '),
    Buffer.from('quoted field')
  ])
  t.deepEqual(unterminated, [{ a: '"unterminated quoted field' }])

  // destroy() clears buffered chunks and stops emitting
  const parser = csv()
  const rows = []
  parser.on('data', (row) => rows.push(row))
  parser.write(Buffer.from('a\n'))
  parser.write(Buffer.from('"part1'))
  parser.write(Buffer.from('part2'))
  parser.destroy()

  t.is(rows.length, 0)
  t.true(Array.isArray(parser._prev) ? parser._prev.length === 0 : parser._prev === null)
})
