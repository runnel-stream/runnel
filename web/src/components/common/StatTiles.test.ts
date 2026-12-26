import { describe, expect, it } from 'vitest'
import { barHeights } from './StatTiles'

describe('barHeights', () => {
  it('draws a few runs beside thousands at the least height, inside the chart', () => {
    const [s, f, c] = barHeights([3000, 2, 0], 3002)
    expect(f).toBe(3)
    expect(c).toBe(0)
    expect(s + f + c).toBeLessThanOrEqual(72)
    expect(s).toBeGreaterThan(60)
  })

  it('draws a small day beside a large one at the least height', () => {
    expect(barHeights([2, 0, 0], 3000)).toEqual([3, 0, 0])
  })

  it('keeps proportions where nothing is too low', () => {
    expect(barHeights([50, 25, 25], 100)).toEqual([36, 18, 18])
  })
})
