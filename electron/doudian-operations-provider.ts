import { z } from 'zod'
import {
  automationActionSchema,
  type PlatformOperationKind,
  type PlatformOperationScope,
  type PlatformOperationValidation,
  type PlatformOperationsPort,
  type PlatformOperationPreparation,
  type PlatformOperationResult,
  type PlatformOperationStoreFacts,
  type PreparedPlatformOperation,
  type PreparePlatformOperationInput,
  type ReceptionEvent,
} from '../src/shared/contracts/platform-operations'

export const DOUDIAN_OPERATIONS_UNSUPPORTED_REASON =
  'unsupported_capability: 抖店接待写入本轮暂未接入；当前仅提供只读店铺与待回复事实'

const ensureResultSchema = z
  .object({
    ok: z.boolean(),
    shopId: z.string().optional(),
    reason: z.string().optional(),
    detail: z.string().optional(),
  })
  .passthrough()
const pendingSnapshotSchema = z
  .object({
    ok: z.boolean(),
    uids: z.array(z.string()).optional(),
    reason: z.string().optional(),
    detail: z.string().optional(),
  })
  .passthrough()
const eventsSchema = z
  .object({
    ok: z.boolean(),
    seq: z.number().int().nonnegative().optional(),
    reason: z.string().optional(),
    detail: z.string().optional(),
  })
  .passthrough()
const storeSchema = z
  .object({
    id: z.string().trim().min(1).max(128),
    platform: z.literal('doudian-client'),
    storeName: z.string().trim().min(1).max(200).optional(),
    mallId: z.string().trim().max(200).optional(),
  })
  .passthrough()

interface DoudianOperationsAdapter {
  ensure(): Promise<unknown>
  pendingSnapshot(): Promise<unknown>
  drainEvents(input?: { sinceSeq?: number }): Promise<unknown>
}

export interface DoudianOperationsProviderOptions {
  workspaceId: string
  getAdapter(storeId: string): unknown
  getStore(storeId: string): unknown
  assertActive(storeId: string): void
  withExclusive?<T>(storeId: string, operation: () => Promise<T>): Promise<T>
  now?(): number
}

export interface DoudianOperationsProvider extends PlatformOperationsPort {
  capability(kind: PlatformOperationKind): string
  dispose(): void
}

function unsupported(kind: PlatformOperationKind): {
  kind: PlatformOperationKind
  available: false
  reason: string
} {
  const detail =
    kind === 'welcome-video'
      ? 'DoudianAdapter 未提供已核验的视频发送能力'
      : kind === 'payment-reminder'
        ? 'DoudianAdapter 未提供订单/催付事实'
        : kind === 'transfer'
          ? 'DoudianAdapter 未提供客服名单/转接事实'
          : '抖店接待写入尚未纳入本轮操作服务'
  return { kind, available: false, reason: `${DOUDIAN_OPERATIONS_UNSUPPORTED_REASON}；${detail}` }
}
const operationKinds: readonly PlatformOperationKind[] = [
  'welcome-text',
  'welcome-image',
  'welcome-video',
  'payment-reminder',
  'transfer',
]
const capabilities = (prefix?: string) =>
  operationKinds.map((kind) => {
    const row = unsupported(kind)
    return prefix ? { ...row, reason: `${prefix}；${row.reason}` } : row
  })

export function createDoudianOperationsProvider(
  options: DoudianOperationsProviderOptions,
): DoudianOperationsProvider {
  const now = options.now ?? Date.now
  const eventSequences = new Map<string, number>()
  let tail: Promise<void> = Promise.resolve()
  let closed = false

  const scoped = <T>(storeId: string, job: () => Promise<T>): Promise<T> => {
    const result = tail.then(() => {
      if (closed) throw Error('抖店接待操作服务已关闭')
      return options.withExclusive ? options.withExclusive(storeId, job) : job()
    })
    tail = result.then(
      () => {},
      () => {},
    )
    return result
  }

  function context(scope: PlatformOperationScope) {
    if (scope.workspaceId !== options.workspaceId) throw Error('工作区已变化')
    options.assertActive(scope.storeId)
    const store = storeSchema.parse(options.getStore(scope.storeId))
    const raw = options.getAdapter(scope.storeId)
    if (
      !raw ||
      typeof raw !== 'object' ||
      !['ensure', 'pendingSnapshot', 'drainEvents'].every(
        (name) => typeof Reflect.get(raw, name) === 'function',
      )
    )
      throw Error('抖店原生只读接口未就绪')
    return { store, adapter: raw as DoudianOperationsAdapter }
  }

  async function read(scope: PlatformOperationScope): Promise<PlatformOperationStoreFacts> {
    return scoped(scope.storeId, async () => {
      const { store, adapter } = context(scope)
      const ensured = ensureResultSchema.safeParse(await adapter.ensure())
      if (!ensured.success) throw Error('抖店客户端返回了无法识别的连接结果')
      const shopId = String(ensured.data.shopId || store.mallId || '').trim()
      if (!shopId) throw Error('抖店客户端未返回 shopId，无法核对接待店铺身份')
      const storeName = store.storeName || store.id
      if (!ensured.data.ok) {
        const reason = ensured.data.detail || ensured.data.reason || '抖店桥接未就绪'
        return {
          storeId: store.id,
          storeName,
          accountId: shopId,
          observedAt: now(),
          capabilities: capabilities(reason),
          buyers: [],
          orders: [],
          agents: [],
          error: `抖店客户端未就绪：${reason}`,
        }
      }
      const pending = pendingSnapshotSchema.safeParse(await adapter.pendingSnapshot())
      if (!pending.success) throw Error('抖店待回复快照格式无效')
      if (!pending.data.ok) {
        const reason = pending.data.detail || pending.data.reason || '待回复快照暂不可读'
        return {
          storeId: store.id,
          storeName,
          accountId: shopId,
          observedAt: now(),
          capabilities: capabilities(reason),
          buyers: [],
          orders: [],
          agents: [],
          error: `抖店待回复事实暂不可读：${reason}`,
        }
      }
      const uids = [
        ...new Set((pending.data.uids ?? []).map((uid) => uid.trim()).filter(Boolean)),
      ].slice(0, 1000)
      return {
        storeId: store.id,
        storeName,
        accountId: shopId,
        observedAt: now(),
        capabilities: capabilities(),
        buyers: uids.map((uid) => ({ uid, name: uid })),
        orders: [],
        agents: [],
      }
    })
  }

  async function observe(scope: PlatformOperationScope): Promise<ReceptionEvent[]> {
    return scoped(scope.storeId, async () => {
      const { adapter } = context(scope)
      const sinceSeq = eventSequences.get(scope.storeId) ?? 0
      const result = eventsSchema.safeParse(await adapter.drainEvents({ sinceSeq }))
      if (!result.success) return []
      const nextSeq = result.data.seq ?? sinceSeq
      if (nextSeq >= sinceSeq) eventSequences.set(scope.storeId, nextSeq)
      // Doudian events are retained for the message monitor. They are not yet
      // verified as visitor/order/transfer facts for the operations scheduler.
      return []
    })
  }

  function capability(kind: PlatformOperationKind): string {
    return unsupported(kind).reason
  }

  async function prepare(
    input: PreparePlatformOperationInput,
  ): Promise<PlatformOperationPreparation> {
    return scoped(input.storeId, async () => {
      context({ workspaceId: input.workspaceId, storeId: input.storeId })
      automationActionSchema.parse(input.action)
      return { status: 'blocked', reason: capability(input.action.kind) }
    })
  }

  async function revalidate(
    prepared: PreparedPlatformOperation,
  ): Promise<PlatformOperationValidation> {
    return scoped(prepared.target.storeId, async () => {
      context({ workspaceId: options.workspaceId, storeId: prepared.target.storeId })
      return { status: 'unavailable', reason: capability(prepared.action.kind) }
    })
  }

  async function execute(
    prepared: PreparedPlatformOperation,
    _guard: { isCurrent(): boolean },
  ): Promise<PlatformOperationResult> {
    return scoped(prepared.target.storeId, async () => ({
      status: 'failed',
      reason: capability(prepared.action.kind),
    }))
  }

  async function inspect(prepared: PreparedPlatformOperation): Promise<PlatformOperationResult> {
    return scoped(prepared.target.storeId, async () => ({
      status: 'uncertain',
      reason: capability(prepared.action.kind),
    }))
  }

  return {
    read,
    observe,
    prepare,
    revalidate,
    execute,
    inspect,
    capability,
    dispose() {
      closed = true
      eventSequences.clear()
    },
  }
}
