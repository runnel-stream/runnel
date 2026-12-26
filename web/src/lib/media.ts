// Media types of ports, as the engine compares them.

// AnyMediaType (internal/pipeline/resolve.go): compatible with every media
// type. It is also what the engine gives a port or input that declares
// none.
export const ANY_MEDIA_TYPE = '*/*'

// compatible reports whether data of media type out may feed an input of
// media type input. Mirrors pipeline.compatible in
// internal/pipeline/resolve.go: equal, or either side */*. Only */* is a
// wildcard there: "application/*" is compared as written. A side that is
// not known here (undefined or "") does not refuse: the engine fills it in
// (AnyMediaType, or the descriptor's) and its verdict is the authority.
export function compatible(out: string | undefined, input: string | undefined): boolean {
  if (!out || !input) return true
  return out === input || out === ANY_MEDIA_TYPE || input === ANY_MEDIA_TYPE
}

// NDJSON_MEDIA_TYPE (pipeline.NDJSONMediaType): LF-terminated records.
export const NDJSON_MEDIA_TYPE = 'application/x-ndjson'

// feedsParallel reports whether an output of media type out may feed a
// parallel node, which splits its input into records. Mirrors recordMedia
// in internal/pipeline/resolve.go, which checkEdges applies to every edge
// into a parallel node: application/x-ndjson or */* only. An out not known
// here (undefined or "") does not refuse; the engine's verdict decides.
export function feedsParallel(out: string | undefined): boolean {
  if (!out) return true
  return out === NDJSON_MEDIA_TYPE || out === ANY_MEDIA_TYPE
}
