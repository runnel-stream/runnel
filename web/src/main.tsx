import { QueryClientProvider } from '@tanstack/react-query'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { HashRouter } from 'react-router-dom'
import '@fontsource-variable/inter'
import '@fontsource-variable/jetbrains-mono'
import '@xyflow/react/dist/style.css'
import './index.css'
import { App } from './App'
import { FrameRoute } from './components/shell/FrameRoute'
import { initTheme } from './components/shell/theme'
import { startFrameRoute } from './lib/frameRoute'
import { createQueryClient } from './queryClient'

initTheme()
startFrameRoute()

const root = document.getElementById('root')
if (!root) throw new Error('no #root element')

createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={createQueryClient()}>
      <HashRouter>
        <FrameRoute />
        <App />
      </HashRouter>
    </QueryClientProvider>
  </StrictMode>,
)
