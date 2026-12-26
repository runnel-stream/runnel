import type { ReactNode } from 'react'

// Badge is a small muted pill for a short label, such as a rill's
// category or a registry's access.
export function Badge({ children }: { children: ReactNode }) {
  return <span className="inline-flex items-center rounded-full bg-muted px-2 py-0.5 text-[11px] font-medium text-muted-foreground">{children}</span>
}
