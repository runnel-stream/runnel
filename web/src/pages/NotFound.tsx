import { SearchX } from 'lucide-react'
import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { EmptyState } from '../components/common/EmptyState'
import { Button } from '../components/ui/button'

interface NotFoundProps {
  title?: string
  body?: ReactNode
  // Where the way-out button goes, and its label.
  to?: string
  toLabel?: string
}

// NotFound is the state of a page whose object (or route) does not exist.
export function NotFound({ title = 'Page not found', body = 'Nothing lives at this address.', to = '/', toLabel = 'Go to the dashboard' }: NotFoundProps) {
  return (
    <EmptyState
      icon={SearchX}
      title={title}
      body={body}
      className="mt-8"
      action={
        <Button asChild variant="outline" size="sm">
          <Link to={to}>{toLabel}</Link>
        </Button>
      }
    />
  )
}
