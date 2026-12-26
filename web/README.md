# Runnel console UI

The console's browser UI: React, TypeScript, Vite, Tailwind. It is built
into `../internal/console/ui/dist/` and embedded in the `runnel-console`
binary, which serves it at `/`. The console image's Dockerfile builds it
in its `web` stage, so building the image needs Node only inside Docker;
`go build` and `go test` need no Node (they embed the placeholder below).

## Build and test

From the repository root:

    make web        # npm ci && npm run build
    make test-web   # npm ci && npm test -- --run

A build overwrites the committed placeholder `dist/index.html`, so
`git status` shows it modified. Never commit the built file; restore the
placeholder with `git checkout internal/console/ui/dist/index.html`.
`dist/assets/` is git-ignored.

## Development

Start the local console proxy (`runnel console`) and note its port, then:

    cd web
    npm ci
    RUNNEL_CONSOLE_PORT=<port> npm run dev

The Vite dev server proxies `/api` to `http://127.0.0.1:$RUNNEL_CONSOLE_PORT`.
The proxy rewrites the Host header to the console's (its DNS-rebinding
guard needs that). Open the console's launch link first so the browser
holds its session cookie for `127.0.0.1`, then open the dev server at
`http://127.0.0.1:5173/`. The console refuses a foreign Origin, which the
browser sends on state-changing requests from the dev server; reads work.
