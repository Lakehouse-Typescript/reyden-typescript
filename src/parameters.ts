export function object(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parameterType(type: unknown): string {
  if (typeof type === 'string') {
    if (/^(STRING|BOOLEAN|INT|INTEGER|BIGINT|DOUBLE|DATE|TIMESTAMP)$/i.test(type)) return type.toUpperCase();
    const decimal = /^DECIMAL\(\s*(\d{1,2})\s*,\s*(\d{1,2})\s*\)$/i.exec(type);
    if (decimal) {
      const precision = Number(decimal[1]);
      const scale = Number(decimal[2]);
      if (precision >= 1 && precision <= 38 && scale <= precision) return `DECIMAL(${precision},${scale})`;
      throw new TypeError('Use DECIMAL(p,s) with 1 <= p <= 38 and 0 <= s <= p');
    }
  }
  throw new TypeError('Expected a supported parameter type');
}

// Only markers become SQL. Every supplied value stays in the parameter array.
export function bind(statement: string, input: unknown) {
  if (!Array.isArray(input)) throw new TypeError('Expected a parameters array');
  const parameters: (string | null)[] = [];
  const markers = new Map<string, string>();
  for (const item of input) {
    if (
      !object(item) ||
      typeof item.name !== 'string' ||
      !/^[A-Za-z_]\w*$/.test(item.name) ||
      markers.has(item.name)
    ) {
      throw new TypeError('Each parameter needs a unique identifier');
    }
    const { type = 'STRING', value = null } = item;
    if (value !== null && typeof value !== 'string') {
      throw new TypeError('Expected a string or null parameter value');
    }
    parameters.push(value);
    markers.set(item.name, `CAST($${parameters.length} AS ${parameterType(type)})`);
  }
  if (!markers.size) return { sql: statement, parameters };

  const token =
    /--[^\r\n]*|\/\*|::|:[a-z_]\w*|\$(?:[\p{L}_][\p{L}\p{N}_]*)?\$|\$\d+|r?['"`]|[\p{L}_][\p{L}\p{N}_$]*/giu;
  let sql = '';
  let start = 0;
  for (let match; (match = token.exec(statement));) {
    const text = match[0];
    if (text === '/*') {
      let depth = 1;
      const delimiter = /\/\*|\*\//g;
      delimiter.lastIndex = token.lastIndex;
      while (depth) {
        const next = delimiter.exec(statement);
        if (!next) throw new TypeError('Unterminated comment');
        depth += next[0] === '/*' ? 1 : -1;
      }
      token.lastIndex = delimiter.lastIndex;
    } else if (text.startsWith('$')) {
      if (!text.endsWith('$')) throw new TypeError('Use named parameters throughout the statement');
      const end = statement.indexOf(text, token.lastIndex);
      if (end < 0) throw new TypeError('Unterminated dollar quote');
      token.lastIndex = end + text.length;
    } else if (/['"`]$/.test(text)) {
      const quote = text.at(-1)!;
      while (token.lastIndex < statement.length) {
        const char = statement[token.lastIndex++];
        if (char === '\\' && text.length === 1 && quote !== '`') token.lastIndex++;
        if (char === quote) {
          if (statement[token.lastIndex] !== quote) break;
          token.lastIndex++;
        }
      }
    } else if (text.startsWith(':') && text !== '::') {
      const marker = markers.get(text.slice(1));
      if (!marker) throw new TypeError(`Missing parameter ${text}`);
      sql += statement.slice(start, match.index) + marker;
      start = token.lastIndex;
    }
  }
  return { sql: sql + statement.slice(start), parameters };
}
