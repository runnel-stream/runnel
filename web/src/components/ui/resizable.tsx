import { useCallback, useEffect, useRef, useState, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react'
import { cn } from './cn'

interface ResizableProps {
  // The edge of its container the panel sits against; the drag handle is
  // on the panel's opposite edge.
  side: 'left' | 'right' | 'top' | 'bottom'
  // Sizes in px: width for left/right, height for top/bottom.
  defaultSize: number
  minSize: number
  maxSize: number
  // When given, the size is kept in localStorage under this key.
  storageKey?: string
  className?: string
  children: ReactNode
}

const keyStep = 16

function clamp(n: number, min: number, max: number) {
  return Math.min(max, Math.max(min, n))
}

function storedSize(key: string | undefined, fallback: number, min: number, max: number): number {
  const raw = key ? localStorage.getItem(key) : null
  const n = raw === null ? NaN : Number(raw)
  return clamp(Number.isFinite(n) ? n : fallback, min, max)
}

// Resizable is a panel whose width (or height) the user drags.
export function Resizable({ side, defaultSize, minSize, maxSize, storageKey, className, children }: ResizableProps) {
  const [size, setSize] = useState(() => storedSize(storageKey, defaultSize, minSize, maxSize))
  const [dragging, setDragging] = useState(false)
  const drag = useRef<{ start: number; size: number } | null>(null)
  const horizontal = side === 'left' || side === 'right'
  // Growing the panel means moving the handle away from its side.
  const sign = side === 'left' || side === 'top' ? 1 : -1

  const save = useCallback((n: number) => storageKey && localStorage.setItem(storageKey, String(Math.round(n))), [storageKey])

  useEffect(() => {
    if (!dragging) return
    const move = (e: globalThis.PointerEvent) => {
      const d = drag.current
      if (!d) return
      const pos = horizontal ? e.clientX : e.clientY
      setSize(clamp(d.size + sign * (pos - d.start), minSize, maxSize))
    }
    // A cancelled pointer (the system took it) ends the drag as a release.
    const up = () => {
      drag.current = null
      setDragging(false)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', up)
    window.addEventListener('pointercancel', up)
    return () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', up)
      window.removeEventListener('pointercancel', up)
    }
  }, [dragging, horizontal, sign, minSize, maxSize])

  // The size is saved once a drag ends, not on every move.
  const wasDragging = useRef(false)
  useEffect(() => {
    if (wasDragging.current && !dragging) save(size)
    wasDragging.current = dragging
  }, [dragging, size, save])

  const onPointerDown = (e: PointerEvent) => {
    e.preventDefault()
    drag.current = { start: horizontal ? e.clientX : e.clientY, size }
    setDragging(true)
  }

  const onKeyDown = (e: KeyboardEvent) => {
    const grow = horizontal ? (sign > 0 ? 'ArrowRight' : 'ArrowLeft') : sign > 0 ? 'ArrowDown' : 'ArrowUp'
    const shrink = horizontal ? (sign > 0 ? 'ArrowLeft' : 'ArrowRight') : sign > 0 ? 'ArrowUp' : 'ArrowDown'
    if (e.key !== grow && e.key !== shrink) return
    e.preventDefault()
    const n = clamp(size + (e.key === grow ? keyStep : -keyStep), minSize, maxSize)
    setSize(n)
    save(n)
  }

  const handleEdge = { left: 'right-0 translate-x-1/2', right: 'left-0 -translate-x-1/2', top: 'bottom-0 translate-y-1/2', bottom: 'top-0 -translate-y-1/2' }[side]

  return (
    <div className={cn('relative shrink-0', dragging && 'select-none', className)} style={horizontal ? { width: size } : { height: size }}>
      {children}
      <div
        role="separator"
        aria-label="Resize"
        aria-orientation={horizontal ? 'vertical' : 'horizontal'}
        aria-valuenow={Math.round(size)}
        aria-valuemin={minSize}
        aria-valuemax={maxSize}
        tabIndex={0}
        onPointerDown={onPointerDown}
        onKeyDown={onKeyDown}
        className={cn(
          'group absolute z-20 flex items-center justify-center focus-visible:outline-none',
          horizontal ? 'inset-y-0 w-2 cursor-col-resize' : 'inset-x-0 h-2 cursor-row-resize',
          handleEdge,
        )}
      >
        <span
          className={cn(
            'rounded-full transition-colors',
            horizontal ? 'h-full w-px' : 'h-px w-full',
            dragging ? 'bg-primary/50' : 'bg-transparent group-hover:bg-primary/25 group-focus-visible:bg-ring',
          )}
        />
      </div>
    </div>
  )
}
