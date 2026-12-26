import { Laptop, Moon, Sun } from 'lucide-react'
import { useState } from 'react'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from '../ui/dropdown-menu'
import { setTheme, storedTheme, type Theme } from './theme'

const icons: Record<Theme, typeof Sun> = { light: Sun, dark: Moon, system: Laptop }
const names: Record<Theme, string> = { light: 'Light', dark: 'Dark', system: 'System' }
const order: Theme[] = ['light', 'dark', 'system']

// ThemeSwitch is a menu button for the colour theme. It shows the current
// choice's icon, and its name too unless compact (the folded sidebar).
export function ThemeSwitch({ compact = false, className }: { compact?: boolean; className?: string }) {
  const [theme, setChoice] = useState<Theme>(storedTheme)
  const Icon = icons[theme]

  const choose = (v: string) => {
    const t = v as Theme
    setTheme(t)
    setChoice(t)
  }

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size={compact ? 'icon' : 'sm'}
          aria-label={`Theme: ${names[theme]}`}
          className={cn('text-muted-foreground hover:text-foreground', !compact && 'justify-start gap-2 px-2', className)}
        >
          <Icon aria-hidden />
          {!compact && <span className="text-xs">{names[theme]} theme</span>}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent side={compact ? 'right' : 'top'} className="min-w-36">
        <DropdownMenuLabel>Theme</DropdownMenuLabel>
        <DropdownMenuRadioGroup value={theme} onValueChange={choose}>
          {order.map((t) => {
            const ItemIcon = icons[t]
            return (
              <DropdownMenuRadioItem key={t} value={t}>
                <ItemIcon aria-hidden className="text-muted-foreground" />
                {names[t]}
              </DropdownMenuRadioItem>
            )
          })}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
