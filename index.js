const { Transform } = require('stream')

const [cr] = Buffer.from('\r')
const [nl] = Buffer.from('\n')
const defaults = {
  escape: '"',
  headers: null,
  mapHeaders: ({ header }) => header,
  mapValues: ({ value }) => value,
  newline: '\n',
  quote: '"',
  raw: false,
  separator: ',',
  skipComments: false,
  skipLines: null,
  maxRowBytes: Number.MAX_SAFE_INTEGER,
  strict: false,
  outputByteOffset: false
}

const DANGEROUS_KEYS = new Set(['__proto__', 'constructor', 'prototype'])

function sanitizeHeader (header) {
  if (typeof header !== 'string') {
    return null
  }

  if (DANGEROUS_KEYS.has(header)) {
    return null
  }

  return header
}

class CsvParser extends Transform {
  constructor (opts = {}) {
    super({ objectMode: true, highWaterMark: 16 })

    if (Array.isArray(opts)) opts = { headers: opts }

    const options = Object.assign({}, defaults, opts)

    options.customNewline = options.newline !== defaults.newline

    for (const key of ['newline', 'quote', 'separator']) {
      if (typeof options[key] !== 'undefined') {
        ([options[key]] = Buffer.from(options[key]))
      }
    }

    // if escape is not defined on the passed options, use the end value of quote
    options.escape = (opts || {}).escape ? Buffer.from(options.escape)[0] : options.quote

    this.state = {
      empty: options.raw ? Buffer.alloc(0) : '',
      escaped: false,
      first: true,
      lineNumber: 0,
      pendingCr: false,
      previousEnd: 0,
      rowLength: 0,
      quoted: false
    }

    this._prev = []
    this._prevLength = 0

    if (options.headers === false) {
      // enforce, as the column length check will fail if headers:false
      options.strict = false
    }

    if (options.headers || options.headers === false) {
      this.state.first = false
    }

    this.options = options
    this.headers = options.headers
    this.bytesRead = 0
  }

  parseCell (buffer, start, end) {
    const { escape, quote } = this.options
    // remove quotes from quoted cells
    if (buffer[start] === quote && buffer[end - 1] === quote) {
      start++
      end--
    }

    let y = start

    for (let i = start; i < end; i++) {
      // check for escape characters and skip them
      if (buffer[i] === escape && i + 1 < end && buffer[i + 1] === quote) {
        i++
      }

      if (y !== i) {
        buffer[y] = buffer[i]
      }
      y++
    }

    return this.parseValue(buffer, start, y)
  }

  parseLine (buffer, start, end, byteOffset = this.bytesRead - buffer.length + start) {
    const { customNewline, escape, mapHeaders, mapValues, quote, separator, skipComments, skipLines } = this.options

    end-- // trim newline
    if (!customNewline && buffer.length && buffer[end - 1] === cr) {
      end--
    }

    const comma = separator
    const cells = []
    let isQuoted = false
    let offset = start

    if (skipComments) {
      const char = typeof skipComments === 'string' ? skipComments : '#'
      if (buffer[start] === Buffer.from(char)[0]) {
        return
      }
    }

    const mapValue = (value) => {
      if (this.state.first) {
        return value
      }

      const index = cells.length
      const header = this.headers[index]

      return mapValues({ header, index, value })
    }

    for (let i = start; i < end; i++) {
      const isStartingQuote = !isQuoted && buffer[i] === quote
      const isEndingQuote = isQuoted && buffer[i] === quote && i + 1 <= end && buffer[i + 1] === comma
      const isEscape = isQuoted && buffer[i] === escape && i + 1 < end && buffer[i + 1] === quote

      if (isStartingQuote || isEndingQuote) {
        isQuoted = !isQuoted
        continue
      } else if (isEscape) {
        i++
        continue
      }

      if (buffer[i] === comma && !isQuoted) {
        let value = this.parseCell(buffer, offset, i)
        value = mapValue(value)
        cells.push(value)
        offset = i + 1
      }
    }

    if (offset < end) {
      let value = this.parseCell(buffer, offset, end)
      value = mapValue(value)
      cells.push(value)
    }

    if (buffer[end - 1] === comma) {
      cells.push(mapValue(this.state.empty))
    }

    const skip = skipLines && skipLines > this.state.lineNumber
    this.state.lineNumber++

    if (this.state.first && !skip) {
      this.state.first = false
      this.headers = cells.map((header, index) => {
        const mapped = mapHeaders({ header, index })

        if (mapped === null) {
          return null
        }

        return sanitizeHeader(mapped)
      })

      this.emit('headers', this.headers)
      return
    }

    if (!skip && this.options.strict && cells.length !== this.headers.length) {
      const e = new RangeError('Row length does not match headers')
      this.emit('error', e)
    } else {
      if (!skip) {
        this.writeRow(cells, byteOffset)
      }
    }
  }

  parseValue (buffer, start, end) {
    if (this.options.raw) {
      return buffer.slice(start, end)
    }

    return buffer.toString('utf-8', start, end)
  }

  writeRow (cells, byteOffset) {
    const headers = (this.headers === false) ? cells.map((value, index) => index) : this.headers

    const row = cells.reduce((o, cell, index) => {
      const header = headers[index]
      if (header === null) return o // skip columns
      if (header !== undefined) {
        o[header] = cell
      } else {
        o[`_${index}`] = cell
      }
      return o
    }, {})

    if (this.options.outputByteOffset) {
      this.push({ row, byteOffset })
    } else {
      this.push(row)
    }
  }

  _destroy (err, cb) {
    this._prev = []
    this._prevLength = 0
    cb(err)
  }

  _flush (cb) {
    if (this._prev.length === 0) return cb()
    if (this.state.pendingCr) {
      this.state.pendingCr = false
      this.options.newline = cr
    }
    const buffer = this._prev.length === 1
      ? this._prev[0]
      : Buffer.concat(this._prev, this._prevLength)
    const byteOffset = this.bytesRead - this._prevLength
    this._prev = []
    this._prevLength = 0
    this.parseLine(buffer, 0, buffer.length + 1, byteOffset) // plus since online -1s
    cb()
  }

  _transform (data, enc, cb) {
    if (typeof data === 'string') {
      data = Buffer.from(data)
    }

    const bufferLength = data.length
    if (bufferLength === 0) {
      return cb()
    }

    if (this.state.pendingCr) {
      this.state.pendingCr = false
      if (data[0] === nl) {
        this.options.newline = nl
      } else {
        this.options.newline = cr
        const rowBuffer = this._prev.length === 1
          ? this._prev[0]
          : Buffer.concat(this._prev, this._prevLength)
        const byteOffset = this.bytesRead - this._prevLength
        this._prev = []
        this._prevLength = 0
        this.state.rowLength = 0
        this.parseLine(rowBuffer, 0, rowBuffer.length, byteOffset)
      }
    }

    const { customNewline, escape, maxRowBytes, quote } = this.options
    const hasCustomEscape = escape !== quote
    const chunkStartOffset = this.bytesRead
    this.bytesRead += bufferLength

    let previousEnd = 0

    for (let i = 0; i < bufferLength; i++) {
      const chr = data[i]

      this.state.rowLength++
      if (this.state.rowLength > maxRowBytes) {
        this._prev = []
        this._prevLength = 0
        return cb(new Error('Row exceeds the maximum size'))
      }

      if (this.state.escaped) {
        this.state.escaped = false
        if (chr === quote) {
          continue
        }
      }

      if (hasCustomEscape && chr === escape) {
        this.state.escaped = true
        continue
      } else if (chr === quote) {
        this.state.quoted = !this.state.quoted
        continue
      }

      if (!this.state.quoted) {
        if (this.state.first && !customNewline) {
          if (chr === nl) {
            this.options.newline = nl
          } else if (chr === cr) {
            if (i + 1 === bufferLength) {
              this.state.pendingCr = true
              continue
            } else if (data[i + 1] !== nl) {
              this.options.newline = cr
            }
          }
        }

        if (chr === this.options.newline) {
          if (this._prev.length > 0) {
            const rowLength = this._prevLength + i + 1
            const byteOffset = chunkStartOffset - this._prevLength
            this._prev.push(data.slice(0, i + 1))
            const rowBuffer = Buffer.concat(this._prev, rowLength)
            this._prev = []
            this._prevLength = 0
            this.parseLine(rowBuffer, 0, rowLength, byteOffset)
          } else {
            this.parseLine(data, previousEnd, i + 1, chunkStartOffset + previousEnd)
          }
          previousEnd = i + 1
          this.state.rowLength = 0
        }
      }
    }

    if (previousEnd < bufferLength) {
      const tail = previousEnd === 0 ? data : data.slice(previousEnd)
      this._prev.push(tail)
      this._prevLength += tail.length
    }

    cb()
  }
}

module.exports = (opts) => new CsvParser(opts)
