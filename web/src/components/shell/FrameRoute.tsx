import { useEffect } from 'react'
import { useLocation } from 'react-router-dom'
import { tellRoute } from '../../lib/frameRoute'

// FrameRoute tells the page that frames the console (the platform's) each
// route the router goes to. It draws nothing.
export function FrameRoute() {
  const location = useLocation()
  useEffect(() => {
    tellRoute()
  }, [location])
  return null
}
