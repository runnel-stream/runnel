// ScanDialog scans a registry for rills, showing each repository as it is
// read, then the candidates found, each installable where it is a rill
// not yet installed. Closing it ends the scan. Everything shown comes from
// image labels, so from whoever built the image: it is text, never HTML.
import { Loader2, RotateCw } from 'lucide-react'
import { useId, useState } from 'react'
import { formatBytes } from '../../lib/format'
import { useInstallRill } from '../../lib/queries'
import { useScan } from '../../lib/scan'
import type { ScanCandidate } from '../../lib/types'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '../ui/dialog'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { useToast } from '../ui/toast'

export function ScanDialog(props: { registry: string; open: boolean; onOpenChange(open: boolean): void }) {
  const { registry, open, onOpenChange } = props
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-4xl">
        <DialogHeader>
          <DialogTitle>Scan: {registry}</DialogTitle>
          <DialogDescription>A scan reads image labels; it never pulls or runs an image.</DialogDescription>
        </DialogHeader>
        {/* Mounted only while open: closing unmounts it, which aborts the
            scan. */}
        {open && <ScanBody registry={registry} />}
      </DialogContent>
    </Dialog>
  )
}

function ScanBody({ registry }: { registry: string }) {
  const [allTags, setAllTags] = useState(false)
  const [run, setRun] = useState(0)
  const scan = useScan(registry, allTags, run)
  const id = useId()
  const again = (
    <Button variant="outline" size="sm" onClick={() => setRun((r) => r + 1)}>
      <RotateCw />
      Scan again
    </Button>
  )

  return (
    <div className="grid min-w-0 gap-4">
      <div className="flex items-center gap-2">
        <Switch id={`${id}-all`} checked={allTags} onCheckedChange={setAllTags} />
        <Label htmlFor={`${id}-all`}>All versions</Label>
        <span className="text-[11px] text-muted-foreground">Read every version, not only the newest.</span>
      </div>

      {(scan.progress.length > 0 || scan.status === 'scanning') && (
        <ul aria-label="Repositories read" className="max-h-40 space-y-0.5 overflow-y-auto font-mono text-xs">
          {scan.progress.map((p, i) => (
            <li key={i} className={p.error ? 'break-words text-destructive' : 'text-muted-foreground'}>
              {p.error ? `${p.repository} — ${p.error}` : `${p.repository} — ${p.tags} tags, ${p.ms} ms`}
            </li>
          ))}
          {scan.status === 'scanning' && (
            <li role="status" className="flex items-center gap-1.5 font-sans text-muted-foreground">
              <Loader2 aria-hidden className="h-3.5 w-3.5 animate-spin" />
              Scanning…
            </li>
          )}
        </ul>
      )}

      {scan.status === 'failed' && (
        <div className="flex items-start justify-between gap-4 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2">
          <p className="whitespace-pre-wrap break-words text-xs text-destructive">{scan.error}</p>
          {again}
        </div>
      )}
      {scan.status === 'stopped' && (
        <div className="flex items-center justify-between gap-4 rounded-md border px-3 py-2">
          <p className="text-xs text-muted-foreground">The scan stopped before it finished.</p>
          {again}
        </div>
      )}
      {scan.status === 'done' && scan.candidates.length === 0 && <p className="text-sm text-muted-foreground">No images found in this registry.</p>}
      {scan.status === 'done' && scan.candidates.length > 0 && (
        // Keyed by the scan, so that a new scan starts every row afresh.
        <Candidates key={`${allTags}-${run}`} registry={registry} candidates={scan.candidates} />
      )}
    </div>
  )
}

function Candidates({ registry, candidates }: { registry: string; candidates: ScanCandidate[] }) {
  return (
    <div className="max-h-[50vh] overflow-y-auto rounded-lg border bg-card">
      <Table className="text-xs">
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Category</TableHead>
            <TableHead>Version</TableHead>
            <TableHead>Size</TableHead>
            <TableHead className="w-0">
              <span className="sr-only">Install</span>
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {candidates.map((c) => (
            <CandidateRow key={`${c.repository}:${c.tag}`} registry={registry} candidate={c} />
          ))}
        </TableBody>
      </Table>
    </div>
  )
}

// CandidateRow is one candidate with its own install: several may run at
// once, each keeping its own state.
function CandidateRow({ registry, candidate: c }: { registry: string; candidate: ScanCandidate }) {
  const install = useInstallRill()
  const { toast } = useToast()
  const name = c.name ?? c.repository
  const installed = c.installed || install.isSuccess

  const last = c.problem ? (
    // A registry's error may be long: it wraps, so that the column stays
    // in view.
    <span className="ml-auto block max-w-[20rem] whitespace-normal break-words text-left text-muted-foreground">{c.problem}</span>
  ) : installed ? (
    <span className="text-muted-foreground">Installed</span>
  ) : (
    <Button
      size="sm"
      variant="outline"
      className="h-7"
      disabled={install.isPending}
      onClick={() =>
        install.mutate(
          { registry, repository: c.repository, tag: c.tag },
          { onSuccess: (answer) => toast({ title: `Installed ${answer.rill}` }) },
        )
      }
    >
      {install.isPending && <Loader2 aria-hidden className="animate-spin" />}
      Install
    </Button>
  )

  return (
    <>
      <TableRow>
        <TableCell title={c.description || c.repository}>
          <div className="font-mono font-medium">{name}</div>
          {c.title && c.title !== name && <div className="max-w-[24rem] break-words text-[11px] text-muted-foreground">{c.title}</div>}
        </TableCell>
        <TableCell>{c.category || <span className="text-muted-foreground">—</span>}</TableCell>
        <TableCell className="font-mono">{c.version}</TableCell>
        <TableCell className="whitespace-nowrap">{formatBytes(c.size)}</TableCell>
        <TableCell className={c.problem ? 'text-right' : 'whitespace-nowrap text-right'}>{last}</TableCell>
      </TableRow>
      {install.isError && (
        <TableRow className="hover:bg-transparent">
          <TableCell colSpan={5} className="pt-0">
            <p role="alert" className="whitespace-pre-wrap break-words text-destructive">
              {install.error.message}
            </p>
          </TableCell>
        </TableRow>
      )}
    </>
  )
}
