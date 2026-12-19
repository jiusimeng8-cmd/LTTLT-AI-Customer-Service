import { describe, expect, it, vi } from 'vitest'
import { createDoudianOperationsProvider } from '../electron/doudian-operations-provider'

function fixture() {
  const adapter = {
    ensure: vi.fn(async () => ({ ok: true, shopId: 'shop-1' })),
    pendingSnapshot: vi.fn(async () => ({ ok: true, count: 2, uids: ['buyer-1', 'buyer-2'] })),
    drainEvents: vi.fn(async () => ({ ok: true, seq: 0, events: [] })),
  }
  const provider = createDoudianOperationsProvider({
    workspaceId: 'workspace-1',
    getAdapter: () => adapter,
    getStore: (id) => ({ id, platform: 'doudian-client', storeName: '抖店夹具' }),
    assertActive: () => {},
    now: () => 1000,
  })
  return { provider, adapter }
}

describe('抖店 operations provider', () => {
  it('读取客户端身份和待回复 UID，进入接待操作服务事实链', async () => {
    const f = fixture()
    const facts = await f.provider.read({ workspaceId: 'workspace-1', storeId: 'store-1' })

    expect(facts).toMatchObject({
      storeId: 'store-1',
      storeName: '抖店夹具',
      accountId: 'shop-1',
      orders: [],
      agents: [],
    })
    expect(facts.buyers).toEqual([
      { uid: 'buyer-1', name: 'buyer-1' },
      { uid: 'buyer-2', name: 'buyer-2' },
    ])
    expect(f.adapter.ensure).toHaveBeenCalledOnce()
    expect(f.adapter.pendingSnapshot).toHaveBeenCalledOnce()
  })

  it('未接入的写入、订单和转接能力返回明确 unsupported 状态，不抛异常', async () => {
    const f = fixture()
    const facts = await f.provider.read({ workspaceId: 'workspace-1', storeId: 'store-1' })
    const unsupported = facts.capabilities.filter((row) => !row.available)

    expect(unsupported).toHaveLength(5)
    expect(unsupported.every((row) => row.reason)).toBe(true)
    expect(unsupported.some((row) => row.reason.includes('unsupported_capability'))).toBe(true)
    expect(
      await f.provider.prepare({
        workspaceId: 'workspace-1',
        runId: 'run-1',
        storeId: 'store-1',
        uid: 'buyer-1',
        action: { kind: 'welcome-text', text: '不应发送' },
      }),
    ).toMatchObject({
      status: 'blocked',
      reason: expect.stringContaining('unsupported_capability'),
    })
    expect(f.provider.capability('payment-reminder')).toContain('unsupported_capability')
  })
})
