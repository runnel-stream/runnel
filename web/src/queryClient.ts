import { QueryClient } from '@tanstack/react-query'
import { ApiError } from './lib/api'

// createQueryClient makes the app's query client. Data is fresh for 5 s,
// so a screen mounted after the event stream filled the cache does not
// read it again at once. A read the server refused (4xx) is not retried;
// others are, once.
export function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 5000,
        retry: (count, err) => !(err instanceof ApiError && err.status >= 400 && err.status < 500) && count < 1,
      },
      mutations: { retry: false },
    },
  })
}
