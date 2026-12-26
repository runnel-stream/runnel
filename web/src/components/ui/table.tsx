import type { ComponentProps, Ref } from 'react'
import { cn } from './cn'

interface TableProps extends ComponentProps<'table'> {
  // The card around the table, which scrolls when it overflows: a height
  // limit for it, and a ref to it (a virtualised body scrolls it).
  containerClassName?: string
  containerRef?: Ref<HTMLDivElement>
}

// A plain table in a bordered card; rows highlight on hover.
export function Table({ className, containerClassName, containerRef, ...props }: TableProps) {
  return (
    <div ref={containerRef} className={cn('w-full overflow-auto rounded-lg border bg-card', containerClassName)}>
      <table className={cn('w-full caption-bottom text-sm', className)} {...props} />
    </div>
  )
}

export function TableHeader({ className, ...props }: ComponentProps<'thead'>) {
  return <thead className={cn('bg-muted/50 [&_tr]:border-b', className)} {...props} />
}

export function TableBody({ className, ...props }: ComponentProps<'tbody'>) {
  return <tbody className={cn('[&_tr:last-child]:border-0', className)} {...props} />
}

export function TableRow({ className, ...props }: ComponentProps<'tr'>) {
  return <tr className={cn('border-b transition-colors hover:bg-muted/40 data-[state=selected]:bg-muted', className)} {...props} />
}

export function TableHead({ className, ...props }: ComponentProps<'th'>) {
  return (
    <th
      className={cn('h-9 px-3 text-left align-middle text-xs font-medium uppercase tracking-wide text-muted-foreground', className)}
      {...props}
    />
  )
}

export function TableCell({ className, ...props }: ComponentProps<'td'>) {
  return <td className={cn('px-3 py-2.5 align-middle', className)} {...props} />
}
