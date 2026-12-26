import { Component, type ReactNode } from 'react'
import { ErrorState } from './ErrorState'

interface PageErrorBoundaryProps {
  // The route: the page is drawn again when it changes.
  resetKey: string
  children: ReactNode
}

interface PageErrorBoundaryState {
  // The message of what was thrown while drawing; null when nothing was.
  message: string | null
}

// PageErrorBoundary stands in for a page that threw while drawing: what
// went wrong, the error's message as text (never its stack or the props
// of the component that threw), and Reload, instead of a blank page.
export class PageErrorBoundary extends Component<PageErrorBoundaryProps, PageErrorBoundaryState> {
  state: PageErrorBoundaryState = { message: null }

  static getDerivedStateFromError(e: unknown): PageErrorBoundaryState {
    return { message: e instanceof Error ? e.message : 'The page could not be drawn.' }
  }

  componentDidUpdate(prev: PageErrorBoundaryProps) {
    if (prev.resetKey !== this.props.resetKey && this.state.message !== null) this.setState({ message: null })
  }

  render() {
    if (this.state.message === null) return this.props.children
    return (
      <div className="mx-auto max-w-xl p-8">
        <ErrorState title="Something went wrong drawing this page." error={this.state.message} onRetry={() => window.location.reload()} retryLabel="Reload" />
      </div>
    )
  }
}
