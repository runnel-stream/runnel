// Parameter placeholders in node config, command, args and env: the
// grammar of internal/params/params.go ("Placeholder grammar"),
// {{$.a.b_c}} with optional spaces inside the braces.
//
// Go's regexp \s is [\t\n\f\r ]; JavaScript's \s matches more (vertical
// tab, Unicode spaces), so the class is spelled out to match exactly what
// the engine matches.
const space = '[\\t\\n\\f\\r ]*'
const pathElem = '[A-Za-z_][A-Za-z0-9_]*'
const placeholder = `\\{\\{${space}\\$\\.(${pathElem}(?:\\.${pathElem})*)${space}\\}\\}`

const exactRe = new RegExp(`^${placeholder}$`)
const anyRe = new RegExp(placeholder)

// isPlaceholder reports whether s is exactly one placeholder (params.go
// exactRe): such a string may stand for a number or a boolean.
export function isPlaceholder(s: string): boolean {
  return exactRe.test(s)
}

// hasPlaceholder reports whether s holds a placeholder anywhere (params.go
// placeholderRe).
export function hasPlaceholder(s: string): boolean {
  return anyRe.test(s)
}
