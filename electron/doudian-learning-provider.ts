import { createHash } from 'node:crypto'
import { z } from 'zod'
import {
  platformLearningIdentitySchema,
  type PlatformLearningChat,
  type PlatformLearningCollectInput,
  type PlatformLearningIdentity,
  type PlatformLearningPage,
  type PlatformLearningProduct,
} from '../src/shared/contracts/platform-learning'

const PLATFORM = 'doudian-client'
export const DOUDIAN_LEARNING_UNSUPPORTED_REASON =
  'unsupported: 抖店商品与聊天主动学习采集尚未接入；本轮只建立客户端店铺身份'

const ensureResultSchema = z
  .object({
    ok: z.boolean(),
    shopId: z.string().optional(),
    reason: z.string().optional(),
    detail: z.string().optional(),
  })
  .passthrough()

interface DoudianAdapter {
  ensure(): Promise<unknown>
}

export interface DoudianLearningProviderOptions {
  getStore(id: string): { id: string; platform: string; mallId?: string } | undefined
  getAdapter(id: string): unknown
  accountId(): string
  assertActive(): void
  now?(): number
}

const fingerprint = (value: unknown) =>
  createHash('sha256').update(JSON.stringify(value)).digest('hex')

export function createDoudianLearningProvider(options: DoudianLearningProviderOptions) {
  const now = options.now ?? Date.now
  let closed = false

  function check() {
    if (closed) throw Error('抖店学习采集端已关闭')
    options.assertActive()
  }

  function storeFor(id: string) {
    check()
    const store = options.getStore(id)
    if (!store || store.id !== id) throw Error('店铺已移除或不属于当前工作区')
    if (store.platform !== PLATFORM) throw Error('此平台的主动学习采集尚未接入')
    return store
  }

  function adapterFor(id: string): DoudianAdapter {
    storeFor(id)
    const raw = options.getAdapter(id)
    if (!raw || typeof raw !== 'object' || typeof Reflect.get(raw, 'ensure') !== 'function')
      throw Error('抖店客户端适配器未就绪，请先打开并连接店铺')
    return raw as DoudianAdapter
  }

  async function identity(storeId: string): Promise<PlatformLearningIdentity> {
    const store = storeFor(storeId)
    const result = ensureResultSchema.safeParse(await adapterFor(storeId).ensure())
    if (!result.success) throw Error('抖店客户端返回了无法识别的店铺身份结果，未建立学习身份')
    if (!result.data.ok) {
      const detail = result.data.detail || result.data.reason || '桥接未就绪'
      throw Error(`抖店客户端未就绪：${detail}`)
    }
    const shopId = String(result.data.shopId || '').trim()
    if (!shopId) throw Error('抖店客户端未返回 shopId，无法建立学习身份')
    if (store.mallId && store.mallId !== shopId)
      throw Error('抖店实际店铺身份与已注册店铺不一致，未建立学习身份')
    const account = options.accountId().trim()
    if (!account) throw Error('当前工作区账号身份未就绪')
    return platformLearningIdentitySchema.parse({
      storeId,
      platform: PLATFORM,
      accountId: fingerprint([account, shopId]),
      platformStoreId: shopId,
    })
  }

  async function assertIdentity(input: PlatformLearningCollectInput) {
    check()
    input.signal.throwIfAborted()
    const expected = platformLearningIdentitySchema.parse(input.identity)
    if (expected.platform !== PLATFORM) throw Error('抖店学习身份的平台不匹配')
    const actual = await identity(expected.storeId)
    if (fingerprint(actual) !== fingerprint(expected))
      throw Error('抖店账号或店铺身份已变化，采集未继续')
    input.signal.throwIfAborted()
    return actual
  }

  async function unsupportedPage<T>(
    input: PlatformLearningCollectInput,
  ): Promise<PlatformLearningPage<T>> {
    const current = await assertIdentity(input)
    return {
      identity: current,
      items: [],
      nextCursor: null,
      exhausted: true,
      scope: DOUDIAN_LEARNING_UNSUPPORTED_REASON,
      capturedAt: now(),
      rangeComplete: false,
    }
  }

  async function collectProducts(
    input: PlatformLearningCollectInput,
  ): Promise<PlatformLearningPage<PlatformLearningProduct>> {
    return unsupportedPage<PlatformLearningProduct>(input)
  }

  async function collectChats(
    input: PlatformLearningCollectInput,
  ): Promise<PlatformLearningPage<PlatformLearningChat>> {
    return unsupportedPage<PlatformLearningChat>(input)
  }

  async function reveal(storeId: string, _source?: 'products' | 'chats'): Promise<void> {
    await identity(storeId)
    throw Error(DOUDIAN_LEARNING_UNSUPPORTED_REASON)
  }

  function dispose() {
    closed = true
  }

  return { identity, collectProducts, collectChats, reveal, dispose }
}
