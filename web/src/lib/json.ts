// Parsing JSON that a person typed. The error is always exactly "Not
// valid JSON.": nothing is taken from the engine's message, which quotes
// the text (V8: `"hunter2" is not valid JSON`), and the text can be a
// secret. The JSON editor itself shows where the text goes wrong.

export type Parsed = { ok: true; value: unknown } | { ok: false; error: string }

export const notJson = 'Not valid JSON.'

export function parseTyped(text: string): Parsed {
  try {
    return { ok: true, value: JSON.parse(text) }
  } catch {
    return { ok: false, error: notJson }
  }
}
