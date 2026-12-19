import { afterEach, describe, expect, it, vi } from 'vitest'
import { createDoudianLearningProvider } from '../electron/doudian-learning-provider'

const providers: ReturnType<typeof createDoudianLearningProvider>[] = []

afterEach(() => {
  for (const provider of providers.splice(0)) provider.dispose()
})

function fixture(shopId = 'shop-1') {
  const adapter = {
    ensure: vi.fn(async () => ({ ok: true, shopId })),
  }
  const provider = createDoudianLearningProvider({
    getStore: (id) => ({ id, platform: 'doudian-client' }),
    getAdapter: () => adapter,
    accountId: () => 'local',
    assertActive: () => {},
    now: () => 1000,
  })
  providers.push(provider)
  return { provider, adapter }
}

describe('抖店学习 provider', () => {
  it('从 ensure 返回的 shopId 建立稳定的学习 identity', async () => {
    const f = fixture()
    const identity = await f.provider.identity('store-1')

    expect(identity).toMatchObject({
      storeId: 'store-1',
      platform: 'doudian-client',
      platformStoreId: 'shop-1',
    })
    expect(identity.accountId).toMatch(/^[a-f0-9]{64}$/)
    expect(f.adapter.ensure).toHaveBeenCalledOnce()
  })

  it('商品和聊天采集返回空的明确 unsupported 范围，不伪造平台资料', async () => {
    const f = fixture()
    const identity = await f.provider.identity('store-1')
    const input = {
      identity,
      range: { maxPages: 1, maxRecords: 10, productStatus: 'all' as const },
      cursor: null,
      signal: new AbortController().signal,
    }

    const products = await f.provider.collectProducts(input)
    const chats = await f.provider.collectChats(input)
    expect(products.items).toEqual([])
    expect(chats.items).toEqual([])
    expect(products.scope).toContain('unsupported')
    expect(chats.scope).toContain('unsupported')
    expect(products.rangeComplete).toBe(false)
    expect(products.scope).not.toContain('尚未接入平台')
  })
})
