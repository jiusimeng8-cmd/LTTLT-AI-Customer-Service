import { createKnowledgeSourcePipeline } from './knowledge/source-pipeline'
import { createKnowledgeImageOcr } from './knowledge/image-ocr'
import { readFile, stat } from 'node:fs/promises'
import { createKnowledgePipelineCoordinator } from './knowledge/pipeline'
import { createKnowledgeCollector } from './knowledge/collector'
import { createKnowledgeDailyCheck } from './knowledge/daily'
import { createCollectedProductWriter } from './collected-products'
import { createKnowledgePlatformProducts } from './knowledge-platform-products'
import { selectProductSpecContext } from './product-spec-context'
import { createKnowledgeCompatibilityPorts } from './knowledge-compatibility'
import { createKnowledgeRepository } from './knowledge'
import { createKnowledgeRuntime, type KnowledgeModelPort } from './knowledge-runtime'
import { createProductCatalog } from './product-catalog'
import { applyStoreZoom } from './store-zoom'
import { createStoreBackendOpener } from './store-backend'
import { createReplyMonitorWindow } from './reply-monitor-window'
import { AiStateRestore, type AiRestoreStore } from './ai-state-restore'
import { StoreAiPreferences } from './store-ai-preferences'
import { StoreSendModes } from './store-send-modes'
import { SendModeAuthorizations } from './send-mode-authorizations'
import { createRequire } from 'node:module'
import { existsSync } from 'node:fs'
import { normalizeReplyInterval, validateReplyInterval } from './reply-pacing'
import { MANUAL_REPLY_KEYWORDS_SCREEN, normalizeManualReplyKeywords } from './manual-reply-keywords'
import path from 'node:path'
import { randomUUID } from 'node:crypto'
import {
  app,
  BrowserWindow,
  safeStorage,
  shell,
  dialog,
  type IpcMainInvokeEvent,
  type WebContents,
} from 'electron'
import {
  createManagedController,
  type ManagedSessionFactory,
  type ManagedTransport,
} from './managed-controller'
import {
  commandSchema,
  snapshotSchema,
  resultSchema,
  intentsSchema,
  emptySnapshot,
  type BackendCommand,
  type BackendEvent,
  type BackendResult,
} from '../src/shared/contracts/backend'
import { isTrustedRenderer, isAppWebContents, createWindow, loadRenderer } from './windows'
import { localVisionCapability } from './model-capabilities'
import { ReviewConsole, type SendProposal } from './review-console'
import { configureDomTextAdapter } from './dom-text-adapter'
import { createAssistedContext } from './generic-phrases'
import { createConversationThread } from './conversation-context'
import type { WorkerObservation } from './message-diagnostics'
import {
  SIM_PLATFORM_ID,
  SIM_PLATFORM_LABEL,
  type SimulatorActionResult,
  type SimulatorStatus,
} from '../src/shared/contracts/simulation'
import { SimHub } from './sim-hub'
import { emptyReview } from '../src/shared/contracts/review'
import { createSimAdapter } from './sim-adapter'
import { createSimManagerFactory } from './sim-manager'
import {
  createXianyuPlatformAdapter,
  XIANYU_PLATFORM_ID,
  XIANYU_PLATFORM_NAME,
  type XianyuAdapter,
} from './xianyu'
import { createSimServer } from './sim-server'
import {
  assistCollectionUrl,
  assistBackendUrl,
  isAllowedAssistUrl,
  createAssistPlatformHost,
  type AssistPlatform,
} from './assist-platform-host'
import { createAssistPlatformCollector } from './assist-platform-collector'
import { createAssistPlatformReader } from './assist-platform-reader'
import { pddDetailId } from './assist-platform-pdd'
import { registerStoreBrowserEnvironment } from './store-browser'
import { createReportingPipeline } from './reporting-pipeline'
import { createStoreSync } from './store-sync-service'
import { createFileScheduler } from './scheduler-storage'
import { createFileReceptionAutomation } from './reception-automation-storage'
import { ReceptionOperationsService } from './reception-operation-service'
import { createPlatformLearningService } from './platform-learning-service'
import { PlatformOrderService } from './platform-order-service'
import { createPddOrderProvider } from './pdd-order-provider'
import { createPddLearningProvider, type PddProductCollectInput } from './pdd-learning-provider'
import { createPddOperationsProvider } from './pdd-operations-provider'
import { createDoudianLearningProvider } from './doudian-learning-provider'
import { createDoudianOperationsProvider } from './doudian-operations-provider'
import { platformLearningOpenSourceSchema } from '../src/shared/contracts/platform-learning'
import type { PlatformLearningCollectInput } from '../src/shared/contracts/platform-learning'
import type { PlatformOperationsPort } from '../src/shared/contracts/platform-operations'
import { RuntimeResourceDisposer } from './runtime-disposal'
import { PlatformWriteCoordinator } from './platform-write-coordinator'
import {
  openAssistPlatformItemSchema,
  refreshAssistPlatformSchema,
  type OpenAssistPlatformItemInput,
  type RefreshAssistPlatformInput,
} from '../src/shared/contracts/platform-items'

interface UpstreamBackend {
  engine?: { worker(storeId: string): WorkerObservation | null }
  snapshot(): unknown
  execute(command: unknown): Promise<unknown>
  stopAi(): void
  dispose(): void
}
interface PlatformHost {
  adapterFactory: (store: { platform: string }, deps: unknown) => unknown
  managerFactory: unknown
  start(): Promise<void>
  close(): Promise<void>
  setPresentation(value: { storeId: string; visible: boolean }): void
}
/** 厂商店铺窗口管理器的只读用法：闲鱼适配器需要拿同一店铺的 WebContents。 */
interface VendorShopManager {
  webContentsOf?(storeId: string): WebContents | null
  stateOf?(storeId: string): Record<string, unknown> | undefined
  open?(storeId: string): Promise<unknown> | unknown
  close?(storeId: string): void
  closeAll?(): void
  restartClient?(storeId: string): Promise<unknown> | unknown
}
type BackendFactory = { createBackend(options: Record<string, unknown>): UpstreamBackend }
type PlatformFactory = { createPlatformHost(options: Record<string, unknown>): PlatformHost }

/** 唯一的第三方入口；最小兼容注入点见来源记录，跨进程数据经过本工程契约校验。 */
function loadFactory<T>(relative: string, method: string): T {
  const loader = createRequire(path.join(__dirname, 'main.cjs'))
  const value: unknown = loader(path.join(__dirname, '..', 'vendor', 'lingtu-runtime', relative))
  if (
    !value ||
    typeof value !== 'object' ||
    !(method in value) ||
    typeof Reflect.get(value, method) !== 'function'
  )
    throw new Error('本地运行时不完整，请恢复 vendor 目录')
  return value as T
}

export function requireAppFrame(event: IpcMainInvokeEvent): BrowserWindow {
  if (
    !event.senderFrame ||
    event.senderFrame !== event.sender.mainFrame ||
    !isAppWebContents(event.sender.id) ||
    !isTrustedRenderer(event.senderFrame.url)
  )
    throw new Error('不允许的业务接口调用来源')
  const win = BrowserWindow.fromWebContents(event.sender)
  if (!win || win.isDestroyed()) throw new Error('应用窗口已关闭')
  return win
}

export function createLocalRuntime(options: {
  dataDir: string
  getWindow: () => BrowserWindow | undefined
  /** Test-only dependency injection; production has no environment or renderer override. */
  managedTransport?: ManagedTransport
  /** Native acceptance can supply a recognizer without requiring OS language packs. */
  recognizeKnowledgeImage?: Parameters<typeof createKnowledgeImageOcr>[0]['recognize']
}) {
  const workspaceId = randomUUID()
  const listeners = new Set<(event: BackendEvent) => void>()
  let closed = false
  let scheduleReporting = () => {}
  let runtimeStarted = false
  const aiRestoreRef: { current?: AiStateRestore } = {}
  let syncScheduler = () => {}
  let suspendKnowledge = () => {}
  // 上游工厂可能在装配期间产生回调，引用就绪前不读取其快照。
  const backendRef: { current?: UpstreamBackend } = {}
  const managed = createManagedController({
    rootDir: options.dataDir,
    factory: loadFactory<ManagedSessionFactory>(
      'electron/managed-session.cjs',
      'createManagedSession',
    ),
    safeStorage,
    openExternal: (url) => shell.openExternal(url),
    stopAi: () => {
      aiRestoreRef.current?.suspend()
      backendRef.current?.stopAi()
    },
    changed: () => {
      aiRestoreRef.current?.accessChanged()
      if (runtimeStarted) void aiRestoreRef.current?.start()
      suspendKnowledge()
      syncScheduler()
      scheduleReporting()
      if (!closed) for (const listener of listeners) listener({ type: 'managed:changed' })
    },
    submitted: (traceId) => review.trace({ type: 'submitted', traceId }),
    transport: options.managedTransport,
  })
  const dataDir = managed.dataDir
  const { Config } = loadFactory<{
    Config: new (options: { file: string }) => {
      all(): { reply: { perUidMinIntervalMs: number } }
      update(patch: { reply: { perUidMinIntervalMs: number } }): void
    }
  }>('desk-v1/src/main/config.js', 'Config')
  const pacingConfigExists = existsSync(path.join(dataDir, 'config.json'))
  const pacingConfig = new Config({ file: path.join(dataDir, 'config.json') })
  const previousInterval = pacingConfig.all().reply.perUidMinIntervalMs
  const nextInterval = pacingConfigExists ? normalizeReplyInterval(previousInterval) : 1000
  if (previousInterval !== nextInterval)
    pacingConfig.update({ reply: { perUidMinIntervalMs: nextInterval } })
  const knowledgeRepository = createKnowledgeRepository({ directory: dataDir, workspaceId })
  const knowledge = createKnowledgeRuntime({
    repository: knowledgeRepository,
    workspaceId,
    assertActive: () => {
      if (closed || !managed.canAccessWorkspace() || managed.snapshot().restartRequired)
        throw Error('当前账号知识库不可用，请切换工作区后重试')
    },
    stores: () => read().stores,
    chooseRestore: async () => {
      const selection = await dialog.showOpenDialog({
        title: '选择知识库备份目录（含manifest.json）',
        properties: ['openDirectory'],
      })
      return selection.canceled ? undefined : selection.filePaths[0]
    },
    changed: () => {
      if (!closed) for (const listener of listeners) listener({ type: 'knowledge:changed' })
    },
    resolveSku: (storeId, productId, question) => {
      const detail = platformProducts.get(storeId, productId)
      if (!detail) return ''
      const context = selectProductSpecContext({
        storeId,
        productId,
        question,
        products: [
          {
            id: productId,
            storeId,
            productId,
            title: detail.title,
            description: '',
            specifications: '',
            price: '',
            enabled: true,
            version: 1,
            updatedAt: 0,
          },
        ],
        details: [detail],
      })
      return context.status === 'selected'
        ? context.products[0]?.skus[0]?.skuId || '__unresolved__'
        : '__unresolved__'
    },
  })
  suspendKnowledge = () => {
    if (!managed.canAccessWorkspace() || managed.snapshot().restartRequired)
      knowledge.cancelCompletions()
  }
  const sendModes = new StoreSendModes(dataDir)
  const sendAuthorizations = new SendModeAuthorizations((id) => sendModes.read(id))
  const replyMonitor = createReplyMonitorWindow({
    getParent: options.getWindow,
    create: (parent) => createWindow({ compact: true, parent }),
    load: (win) => loadRenderer(win, '/reply-monitor'),
  })
  const reporting = createReportingPipeline(dataDir)
  const disposeBrowserEnvironment = registerStoreBrowserEnvironment({
    app,
    namespace: managed.partitionNamespace,
    chromiumVersion: process.versions.chrome,
    userDataDir: app.getPath('userData'),
  })
  const assistHost = createAssistPlatformHost({
    namespace: managed.partitionNamespace,
    getParent: options.getWindow,
    createWindow: (partition) =>
      new BrowserWindow({
        width: 1200,
        height: 850,
        show: false,
        autoHideMenuBar: true,
        webPreferences: {
          partition,
          sandbox: true,
          contextIsolation: true,
          nodeIntegration: false,
          backgroundThrottling: false,
        },
      }),
  })
  let logWindow: BrowserWindow | undefined
  const notifyReview = () => {
    scheduleReporting()
    if (!closed) for (const listener of listeners) listener({ type: 'review:changed' })
  }
  const read = () => {
    const masked = emptySnapshot()
    masked.capabilities.modelMode = managed.active.mode
    // 本机与托管账号共用同一工作区；仅在本地后端尚未装配时使用空快照。
    const snapshot = snapshotSchema.parse({
      ...(backendRef.current ? (backendRef.current.snapshot() as Record<string, unknown>) : masked),
      workspaceId,
      managed: managed.snapshot(),
    })
    return {
      ...snapshot,
      stores: snapshot.stores.map((store) => ({
        ...store,
        sendMode: sendModes.read(store.id).mode,
        aiRestore: aiRestoreRef.current?.state(store.id),
      })),
    }
  }
  const assistStores = () => {
    if (closed) return []
    const raw = backendRef.current?.snapshot() as
      | { stores?: { id: string; storeName: string; platform: string; mallId?: string }[] }
      | undefined
    return (raw?.stores ?? []).map((store) => ({
      id: store.id,
      storeName: store.storeName,
      platform: store.platform,
      identityId: store.mallId || undefined,
    }))
  }
  const assistDetails = new Map<string, string>()
  const observedAssistDetails = new Map<string, string>()
  const assistCollector = createAssistPlatformCollector({
    timeoutMs: 60000,
    workspaceId,
    stores: assistStores,
    changed: () => {
      if (!closed) for (const listener of listeners) listener({ type: 'assist-platform:changed' })
    },
    read: createAssistPlatformReader({
      page: assistHost.page,
      collectionPage: assistHost.collectionPage,
      refreshQuery: assistHost.refreshQuery,
      turnPage: assistHost.turnPage,
      observeAfterSaleDetail: assistHost.observeAfterSaleDetail,
      observeTicketDetail: assistHost.observeTicketDetail,
      rememberDetail: (storeId, kind, id, url) => {
        observedAssistDetails.set(`${storeId}:${kind}:${id}`, url)
        if (observedAssistDetails.size > 1000)
          observedAssistDetails.delete(observedAssistDetails.keys().next().value!)
      },
      identityScript: () =>
        loadFactory<{
          buildIdentityScript(options: { timeoutMs: number; refresh?: boolean }): string
        }>('desk-v1/src/adapters/pdd-identity.js', 'buildIdentityScript').buildIdentityScript({
          timeoutMs: 5000,
          refresh: true,
        }),
    }),
  })
  const assistSnapshot = () => {
    const snapshot = assistCollector.snapshot()
    const published = new Set(
      snapshot.stores.flatMap((store) =>
        store.items.map((item) => `${store.storeId}:${store.kind}:${item.id}`),
      ),
    )
    for (const key of published) {
      const target = observedAssistDetails.get(key)
      if (target) {
        assistDetails.set(key, target)
        observedAssistDetails.delete(key)
      }
    }
    for (const key of assistDetails.keys()) if (!published.has(key)) assistDetails.delete(key)
    return snapshot
  }
  const review = new ReviewConsole(
    read,
    notifyReview,
    (id) => backendRef.current?.engine?.worker(id) ?? undefined,
    { readMode: (id) => sendModes.read(id) },
  )
  const traceWithKnowledge = (event: unknown) => {
    const id = review.trace(event)
    if (id && event && typeof event === 'object' && Reflect.get(event, 'type') === 'request')
      knowledge.captureTrace(id, Reflect.get(event, 'knowledge'))
    return id
  }
  const traceModel = (event: unknown) => {
    if (managed.active.mode === 'managed' && event && typeof event === 'object')
      return traceWithKnowledge({
        ...event,
        model: managed.snapshot().session.account?.capabilities?.model || '托管模型（待授权）',
      })
    return traceWithKnowledge(event)
  }
  async function openLogs() {
    if (logWindow && !logWindow.isDestroyed()) {
      logWindow.show()
      logWindow.focus()
      return
    }
    const win = createWindow()
    logWindow = win
    win.setAlwaysOnTop(true)
    const parent = options.getWindow()
    const closeLog = () => {
      if (!win.isDestroyed()) win.destroy()
    }
    parent?.once('closed', closeLog)
    win.once('closed', () => {
      logWindow = undefined
      parent?.removeListener('closed', closeLog)
    })
    try {
      await loadRenderer(win, '/logs')
      // 首次绘制事件可能晚于页面加载；显式打开日志不能无限等待隐藏窗口绘制。
      if (!win.isDestroyed()) {
        win.show()
        win.focus()
      }
    } catch (error) {
      closeLog()
      throw error
    }
  }
  // 本机模拟店铺的数据只落在本地数据目录：主进程独占读写，渲染层只经业务快照看到结果。
  const simHub = new SimHub({ file: path.join(dataDir, 'simulator-stores.json') })
  const simStores = () => {
    if (closed) return []
    return read()
      .stores.filter((store) => store.platform === SIM_PLATFORM_ID)
      .map((store) => ({ storeId: store.id, storeName: store.storeName }))
  }
  // 顾客模拟页只监听回环地址、只服务本机模拟店铺，地址里带本次运行的一次性口令。
  const simServer = createSimServer({
    hub: simHub,
    listStores: simStores,
    ensureStore(storeId: string) {
      const store = simStores().find((item) => item.storeId === storeId)
      if (!store) return false
      // 页面能在店铺关闭后继续加载，但消息只有在店铺打开（采集启动）后才会进入业务会话。
      if (!simHub.isOpen(storeId)) simHub.attach(storeId, store.storeName)
      return true
    },
    log: (message: string) => console.log(`[模拟顾客页] ${message}`),
  })
  const host = loadFactory<PlatformFactory>(
    'electron/platform-host.cjs',
    'createPlatformHost',
  ).createPlatformHost({
    dataDir,
    partitionNamespace: managed.partitionNamespace,
    allowExternalClient: true,
    getWindow: options.getWindow,
  })
  const platformAdapters = new Map<string, unknown>()
  const xianyuAdapters = new Map<string, XianyuAdapter>()
  let vendorManager: VendorShopManager | undefined
  const createVendorManager = host.managerFactory as (
    deps: Record<string, unknown>,
  ) => VendorShopManager
  const operationAdapters = new Map<string, unknown>()
  const platformWrites = new PlatformWriteCoordinator()
  const platformProducts = createKnowledgePlatformProducts({
    repository: knowledgeRepository,
    assertActive: () => assertActive(),
    assertStore: (storeId) => {
      if (!providerStore(storeId)) throw Error('店铺已移除')
    },
  })
  const backend = loadFactory<BackendFactory>(
    'electron/backend.cjs',
    'createBackend',
  ).createBackend({
    dataDir,
    // 项目自有平台 id 由这里注入，拼多多/抖店等真实平台的默认清单不受影响。
    extraPlatforms: [
      { id: SIM_PLATFORM_ID, label: SIM_PLATFORM_LABEL },
      { id: XIANYU_PLATFORM_ID, label: XIANYU_PLATFORM_NAME },
    ],
    adapterFactory: (
      store: { id: string; storeName?: string; platform: string },
      deps: unknown,
    ) => {
      let adapter: unknown
      if (store.platform === SIM_PLATFORM_ID) {
        adapter = createSimAdapter(store, simHub)
      } else if (store.platform === XIANYU_PLATFORM_ID) {
        // 闲鱼页面由厂商 ShopWindowManager 按 desk-v1 的 entryUrl 建好；
        // 适配器只拿同一店铺的 WebContents 注入桥，不另开窗口。
        const xianyu = createXianyuPlatformAdapter({
          store,
          getWebContents: () => vendorManager?.webContentsOf?.(store.id) ?? null,
          logger: (deps as { logger?: unknown } | undefined)?.logger,
          // 商家在内嵌页扫码后，重跑一次厂商健康检查，把在线/登录状态写回快照。
          onAuthenticated: () => {
            const manager = vendorManager
            if (!manager?.open) return
            Promise.resolve(manager.open(store.id)).catch(() => undefined)
          },
        })
        xianyuAdapters.set(store.id, xianyu)
        adapter = xianyu
      } else {
        // 必须先做文案改写再交给厂商工厂：厂商适配器表里没有 sim-local，未知平台会直接抛错。
        adapter = configureDomTextAdapter(
          store.platform,
          host.adapterFactory(store, deps),
          undefined,
          (uid, text) => sendAuthorizations.consume(store.id, uid, text),
        )
      }
      platformAdapters.set(store.id, adapter)
      if (store.platform === 'pdd-web' || store.platform === 'doudian-client') {
        // Doudian exposes sendText/focusConversation and may omit reviewHistory;
        // bind only wraps methods that exist, so it can share the store mutex safely.
        const coordinated = platformWrites.bind(store.id, adapter)
        operationAdapters.set(store.id, coordinated.operations)
        return coordinated.backend
      }
      return adapter
    },
    managerFactory: createSimManagerFactory(
      (deps) => {
        vendorManager = createVendorManager(deps)
        return vendorManager
      },
      simHub,
      {
        // 闲鱼适配器的 readiness 结果是登录态的唯一来源；未检查过时保持 null。
        authenticatedFor: (storeId) => xianyuAdapters.get(storeId)?.authenticated() ?? null,
        // 打开店铺后从 cookie 读登录名回填店名；页面聊天区昵称可能被打码。
        identityFor: async (storeId) => (await xianyuAdapters.get(storeId)?.identity()) ?? null,
      },
    ),
    safeStorage,
    modelMode: managed.active.mode,
    managedChat: (
      payload: { client_request_id: string; messages: unknown },
      requestOptions: { signal?: AbortSignal; traceId?: string },
    ) => managed.chat(payload, requestOptions),
    managedReady: () => managed.ready(),
    managedCapabilities: () => managed.capabilities(),
    localVisionSupport: localVisionCapability,
    knowledgePorts: createKnowledgeCompatibilityPorts(knowledgeRepository),
    knowledgeContext: knowledge.context,
    onKnowledgeModel: (port: KnowledgeModelPort) =>
      knowledge.setModel({
        complete: port.complete,
        // Keep bulk learning below the managed service's standard five-per-minute ceiling.
        minimumIntervalMs: () => (managed.active.mode === 'managed' ? 13000 : 0),
        identity: () =>
          JSON.stringify(
            managed.active.mode === 'managed'
              ? [
                  'managed',
                  managed.active.apiOrigin,
                  managed.snapshot().session.account?.capabilities?.model ?? 'unavailable',
                ]
              : ['local', read().config.ai.baseUrl, read().config.ai.model],
          ),
        vision: () =>
          managed.active.mode === 'managed'
            ? {
                supported: managed.snapshot().session.account?.capabilities?.vision === true,
                maxImages: Math.max(
                  0,
                  Math.min(4, managed.snapshot().session.account?.capabilities?.maxImages ?? 0),
                ),
                reason: '当前托管账号未提供图片学习能力',
              }
            : port.vision(),
      }),
    prepareModelContext: createAssistedContext(traceModel),
    resolveConversationThread: createConversationThread(() => read().conversations),
    beforeSend: (proposal: SendProposal) => {
      knowledge.guardProposal(proposal)
      const decision =
        read().stores.find((store) => store.id === proposal.storeId)?.platform === 'pdd-web'
          ? sendAuthorizations.authorize(proposal, () => review.propose(proposal))
          : review.propose(proposal)
      // 新候选只显示不抢焦点的小监控窗，批准及自动模式均由统一发送门复核。
      void replyMonitor.open().catch(() => notifyReview())
      return decision
    },
    onModelTrace: traceModel,
    onRuntimeEvent: (event: unknown) => {
      review.event(event)
      void aiRestoreRef.current?.event(event)
      if (event && typeof event === 'object') {
        const type = Reflect.get(event, 'type')
        if (type === 'reply:review-result') {
          const storeId = Reflect.get(event, 'storeId'),
            uid = Reflect.get(event, 'uid')
          if (typeof storeId === 'string' && typeof uid === 'string')
            sendAuthorizations.release(storeId, uid)
        }
        if (type === 'reply:error') void replyMonitor.open().catch(() => notifyReview())
      }
    },
    allowExternalClient: true,
    onEvent(event: unknown) {
      if (closed || !event || typeof event !== 'object') return
      const type = Reflect.get(event, 'type')
      if (typeof type !== 'string') return
      const revision: unknown = Reflect.get(event, 'revision')
      const safeEvent: BackendEvent = {
        type,
        ...(typeof revision === 'number' ? { revision } : {}),
      }
      if (backendRef.current) review.sync()
      scheduleReporting()
      for (const listener of listeners) listener(safeEvent)
    },
  })
  backendRef.current = backend
  const localBackend = backend
  const aiRestore = new AiStateRestore({
    preferences: new StoreAiPreferences(dataDir),
    stores: () => {
      const raw = localBackend.snapshot() as { stores?: AiRestoreStore[] }
      return raw.stores ?? []
    },
    allowed: () =>
      !closed &&
      managed.canAccessWorkspace() &&
      !managed.snapshot().restartRequired &&
      (managed.active.mode === 'local' || managed.snapshot().session.status === 'signed_in'),
    verifyIdentity: async (id) => {
      const adapter = platformAdapters.get(id)
      if (!adapter || typeof adapter !== 'object') return undefined
      const reader: unknown = Reflect.get(adapter, 'readIdentity')
      if (typeof reader !== 'function') return undefined
      const fresh: unknown = await Reflect.apply(reader, adapter, [{ refresh: true }])
      if (
        !fresh ||
        typeof fresh !== 'object' ||
        Reflect.get(fresh, 'authenticated') !== true ||
        Reflect.get(fresh, 'identityError')
      )
        return undefined
      const mallId: unknown = Reflect.get(fresh, 'mallId'),
        customerServiceId: unknown = Reflect.get(fresh, 'customerServiceId')
      const store = (localBackend.snapshot() as { stores?: AiRestoreStore[] }).stores?.find(
        (row) => row.id === id,
      )
      if (
        !store ||
        typeof mallId !== 'string' ||
        !mallId.trim() ||
        typeof customerServiceId !== 'string' ||
        !customerServiceId.trim()
      )
        return undefined
      return { platform: store.platform, mallId, customerServiceId }
    },
    modelBlocked: () => Boolean((localBackend.snapshot() as { modelIssue?: unknown }).modelIssue),
    execute: (command) => localBackend.execute(command),
    changed: () => {
      if (!closed) for (const listener of listeners) listener({ type: 'backend:changed' })
    },
  })
  aiRestoreRef.current = aiRestore
  const productCatalog = createProductCatalog({
    directory: dataDir,
    getPlatformProduct: platformProducts.get,
    execute: (command) => localBackend.execute(command),
    assertActive: () => {
      if (closed || !managed.canAccessWorkspace()) throw Error('商品知识工作区已关闭或不可访问')
    },
    assertStore: (storeId) => {
      const snapshot = snapshotSchema.parse({
        ...(localBackend.snapshot() as Record<string, unknown>),
        workspaceId,
      })
      if (!snapshot.stores.some((store) => store.id === storeId)) throw Error('店铺不存在')
    },
  })
  let reportingQueued = false
  scheduleReporting = () => {
    if (reportingQueued || closed || !managed.canAccessWorkspace()) return
    reportingQueued = true
    queueMicrotask(() => {
      reportingQueued = false
      if (closed || !managed.canAccessWorkspace()) return
      reporting.observe(snapshotSchema.parse({ ...read(), review: review.snapshot() }))
    })
  }
  const assertActive = () => {
    if (closed) throw new Error('本地服务已关闭，请重启软件')
  }
  const providerStore = (id: string) => {
    assertActive()
    const raw = localBackend.snapshot() as {
      stores?: {
        id: string
        storeName: string
        platform: string
        mallId?: string
        aiEnabled: boolean
      }[]
    }
    return raw.stores?.find((store) => store.id === id)
  }
  // 平台事实归属于店铺本身；软件账号不再参与来源键，避免登录前后同一店铺被拆成两套数据。
  const accountId = () => 'local'
  const openStoreBackend = createStoreBackendOpener({
    assertActive,
    getStore: providerStore,
    open: (store) => assistHost.open(store, assistBackendUrl(store.platform)),
    close: assistHost.closeStore,
  })
  const providerOptions = {
    namespace: managed.partitionNamespace,
    getStore: providerStore,
    getAdapter: (id: string) => platformAdapters.get(id),
    accountId,
    assertActive,
    identityScript: () =>
      loadFactory<{ buildIdentityScript(input: { timeoutMs: number; refresh: boolean }): string }>(
        'desk-v1/src/adapters/pdd-identity.js',
        'buildIdentityScript',
      ).buildIdentityScript({ timeoutMs: 5000, refresh: true }),
  }
  const pddLearningProvider = createPddLearningProvider(providerOptions)
  const doudianLearningProvider = createDoudianLearningProvider({
    getStore: providerStore,
    getAdapter: (id: string) => platformAdapters.get(id),
    accountId,
    assertActive,
  })
  const learningProvider = {
    async identity(storeId: string) {
      const store = providerStore(storeId)
      if (!store) throw Error('店铺已移除')
      if (!platformAdapters.has(storeId)) {
        await localBackend.execute({ action: 'open-store', storeId })
        assertActive()
        if (!providerStore(storeId)) throw Error('店铺已移除')
      }
      return store.platform === 'doudian-client'
        ? doudianLearningProvider.identity(storeId)
        : pddLearningProvider.identity(storeId)
    },
    collectProducts(input: PddProductCollectInput) {
      return input.identity.platform === 'doudian-client'
        ? doudianLearningProvider.collectProducts(input)
        : pddLearningProvider.collectProducts(input)
    },
    collectChats(input: PlatformLearningCollectInput) {
      return input.identity.platform === 'doudian-client'
        ? doudianLearningProvider.collectChats(input)
        : pddLearningProvider.collectChats(input)
    },
    reveal(storeId: string, source: 'products' | 'chats') {
      const store = providerStore(storeId)
      if (!store) throw Error('店铺已移除')
      return store.platform === 'doudian-client'
        ? doudianLearningProvider.reveal(storeId, source)
        : pddLearningProvider.reveal(storeId, source)
    },
    dispose() {
      pddLearningProvider.dispose()
      doudianLearningProvider.dispose()
    },
  }
  const knowledgePipeline = createKnowledgePipelineCoordinator()
  knowledgePipeline.register(
    createKnowledgeCollector({
      repository: knowledgeRepository,
      provider: learningProvider,
      readImage: pddLearningProvider.readProductImage,
      assertActive,
      getStore: providerStore,
      changed: () => {
        if (!closed) for (const listener of listeners) listener({ type: 'knowledge:changed' })
      },
    }),
  )
  knowledgePipeline.register(
    createKnowledgeSourcePipeline({
      repository: knowledgeRepository,
      imageOcr: createKnowledgeImageOcr({
        repository: knowledgeRepository,
        assertActive,
        assertStore: knowledge.assertStore,
        recognize: options.recognizeKnowledgeImage,
      }),
      assertStore: knowledge.assertStore,
      model: {
        complete: knowledge.complete,
        vision: knowledge.vision,
        identity: knowledge.modelIdentity,
        minimumIntervalMs: knowledge.modelMinimumIntervalMs,
      },
      assertActive,
      changed: () => {
        if (!closed) for (const listener of listeners) listener({ type: 'knowledge:changed' })
      },
      chats: () => read().conversations,
      chooseFiles: async () => {
        const result = await dialog.showOpenDialog({
          title: '选择知识资料',
          properties: ['openFile', 'multiSelections'],
          filters: [
            {
              name: '知识资料',
              extensions: [
                'pdf',
                'docx',
                'xlsx',
                'csv',
                'txt',
                'md',
                'png',
                'jpg',
                'jpeg',
                'webp',
                'gif',
                'bmp',
                'json',
              ],
            },
          ],
        })
        assertActive()
        if (result.canceled) return []
        if (result.filePaths.length > 100) throw Error('一次最多100份资料')
        return Promise.all(
          result.filePaths.map(async (file) => {
            const info = await stat(file)
            if (!info.isFile() || info.size > 100 * 1024 * 1024)
              throw Error('仅接受100MB以内普通文件')
            return { name: path.basename(file), bytes: await readFile(file) }
          }),
        )
      },
    }),
  )
  knowledge.setPipeline(knowledgePipeline)
  const knowledgeDaily = createKnowledgeDailyCheck({
    repository: knowledgeRepository,
    available: () => runtimeStarted && !closed && managed.canAccessWorkspace(),
    stores: () =>
      read()
        .stores.filter(
          (store) =>
            // 抖店身份/接待只读链路已接通；商品采集尚未接入，日检保持 PDD-only。
            store.platform === 'pdd-web' &&
            store.runtime.authenticated === true &&
            store.runtime.open,
        )
        .map((store) => store.id),
    start: (storeId, bindingIds) =>
      knowledgePipeline.request({ action: 'start', kind: 'daily-check', storeId, bindingIds }),
  })
  const productWriter = createCollectedProductWriter({
    savePlatformProduct: platformProducts.upsert,
    execute: async (command) => {
      if (command.action !== 'list-products') return localBackend.execute(command)
      assertActive()
      if (!providerStore(command.storeId)) throw Error('店铺已移除')
      const offset = typeof command.values.offset === 'number' ? command.values.offset : 0,
        limit = typeof command.values.limit === 'number' ? command.values.limit : 100
      const result = knowledgeRepository.listProducts({ storeId: command.storeId, offset, limit })
      return {
        status: 'ok',
        message: '',
        data: {
          ...result,
          items: result.items.map((row) => ({
            id: row.binding.id,
            storeId: row.binding.storeId,
            productId: row.binding.productId,
            title: row.binding.title || row.canonical.title,
            description: '',
            specifications: '',
            price: '',
            enabled: false,
            version: row.binding.revision,
            updatedAt: row.binding.updatedAt,
          })),
        },
      }
    },
    assertActive,
    assertStore: (storeId) => {
      if (!providerStore(storeId)) throw Error('店铺已移除')
    },
    assertIdentity: async (expected) => {
      assertActive()
      const actual = await learningProvider.identity(expected.storeId)
      assertActive()
      if (
        actual.accountId !== expected.accountId ||
        actual.platformStoreId !== expected.platformStoreId ||
        actual.storeId !== expected.storeId ||
        actual.platform !== expected.platform
      )
        throw Error('采集商品保存前账号或店铺身份已变化')
    },
  })
  const learning = createPlatformLearningService({
    directory: dataDir,
    workspaceId,
    port: {
      ...learningProvider,
      storeProducts: productWriter.write,
      assertActive,
      async listPacks() {
        assertActive()
        const result = resultSchema.parse(
          await localBackend.execute({ action: 'list-intent-packs', values: {} }),
        )
        assertActive()
        return intentsSchema.parse(result.data).packs
      },
      async savePack(pack) {
        assertActive()
        const result = resultSchema.parse(
          await localBackend.execute({ action: 'save-intent-pack', values: pack }),
        )
        assertActive()
        const id = typeof result.data.id === 'string' ? result.data.id : ''
        if (!id) throw Error('知识包未返回有效ID')
        return { id }
      },
    },
  })
  const orderProvider = createPddOrderProvider(providerOptions)
  const orders = new PlatformOrderService({ directory: dataDir, workspaceId, port: orderProvider })
  const featureParent = options.getWindow()
  const closeFeatureWindows = () => {
    learningProvider.dispose()
    orderProvider.dispose()
  }
  featureParent?.once('closed', closeFeatureWindows)
  const storeSync = createStoreSync({
    directory: path.join(dataDir, 'store-sync-backups'),
    port: {
      snapshot: read,
      assertActive,
      execute: async (command) => {
        assertActive()
        if (command.workspaceId !== workspaceId) throw new Error('工作区已改变，请刷新')
        if (['save-product', 'remove-product', 'import-products'].includes(command.action))
          throw Error('商品跨店同步请在知识库明确关联目标商品；旧复制及回滚不再改写共享知识')
        const { workspaceId: _workspaceId, ...raw } = command
        void _workspaceId
        const result = resultSchema.parse(await localBackend.execute(raw))
        assertActive()
        return result
      },
    },
  })
  const pddOperationsProvider = createPddOperationsProvider({
    ...providerOptions,
    workspaceId,
    getAdapter: (id: string) => operationAdapters.get(id),
    withExclusive: (storeId, operation) => platformWrites.exclusive(storeId, operation),
    transferKeywords: (storeId) => {
      const snapshot = read()
      return snapshot.handoffByStore[storeId]?.keywords ?? snapshot.config.safety.handoffKeywords
    },
  })
  const doudianOperationsProvider = createDoudianOperationsProvider({
    workspaceId,
    getStore: providerStore,
    getAdapter: (id: string) => operationAdapters.get(id),
    assertActive: (storeId) => {
      if (!providerStore(storeId)) throw Error('店铺已移除')
    },
    withExclusive: (storeId, operation) => platformWrites.exclusive(storeId, operation),
  })
  const operationProviderForStore = (storeId: string): PlatformOperationsPort => {
    const store = providerStore(storeId)
    if (!store) throw Error('店铺已移除')
    if (store.platform === 'pdd-web') return pddOperationsProvider
    if (store.platform === 'doudian-client') return doudianOperationsProvider
    throw Error('当前平台原生接待操作尚未接通')
  }
  const operationsProvider: PlatformOperationsPort = {
    read: (scope) => operationProviderForStore(scope.storeId).read(scope),
    observe: (scope) => operationProviderForStore(scope.storeId).observe(scope),
    prepare: (input) => operationProviderForStore(input.storeId).prepare(input),
    revalidate: (prepared) =>
      operationProviderForStore(prepared.target.storeId).revalidate(prepared),
    execute: (prepared, options) =>
      operationProviderForStore(prepared.target.storeId).execute(prepared, options),
    inspect: (prepared) => {
      const provider = operationProviderForStore(prepared.target.storeId)
      return provider.inspect
        ? provider.inspect(prepared)
        : Promise.resolve({
            status: 'uncertain' as const,
            reason: '平台未提供只读结果核对，请打开原平台人工核对',
          })
    },
  }
  const scheduler = createFileScheduler({
    timedTasksEnabled: false,
    workspaceId,
    directory: dataDir,
    validateTask: (task) => {
      assertActive()
      const snapshot = read()
      if (!snapshot.stores.some((store) => store.id === task.storeId))
        throw new Error('店铺不存在或已移除')
    },
    capability: (task) => {
      if (closed || !managed.canAccessWorkspace()) return '当前账号工作区不可用'
      const snapshot = read()
      const store = snapshot.stores.find((store) => store.id === task.storeId)
      if (!store) return '店铺不存在或已移除'
      if (store.platform === 'doudian-client')
        return doudianOperationsProvider.capability(task.action.kind)
      if (store.platform !== 'pdd-web') return '当前平台原生接待操作尚未接通；任务未发送'
      return ''
    },
  })
  const automation = createFileReceptionAutomation({
    directory: dataDir,
    scheduler,
    encryption: safeStorage,
  })
  const operations = new ReceptionOperationsService({
    workspaceId,
    stores: () =>
      read()
        .stores.filter((store) => ['pdd-web', 'doudian-client'].includes(store.platform))
        .map((store) => store.id),
    scheduler,
    automation,
    port: operationsProvider,
    isCurrent: () => !closed && managed.canAccessWorkspace(),
  })
  syncScheduler = () => {
    if (!runtimeStarted || closed) return
    try {
      if (managed.canAccessWorkspace()) operations.start()
      else {
        operations.pause()
        orders.pause()
      }
    } catch {
      scheduler.lastError = '调度服务未能恢复，请检查磁盘或重启后刷新核对'
    }
  }
  review.sync()
  scheduleReporting()
  const disposer = new RuntimeResourceDisposer([
    () => knowledgeDaily.dispose(),
    () => storeSync.dispose(),
    () => operations.dispose(),
    () => doudianOperationsProvider.dispose(),
    () => platformWrites.dispose(),
    () => featureParent?.removeListener('closed', closeFeatureWindows),
    () => learning.dispose(),
    () => learningProvider.dispose(),
    () => orders.dispose(),
    () => orderProvider.dispose(),
    () => platformAdapters.clear(),
    () => operationAdapters.clear(),
    () => scheduler.dispose(),
    () => assistCollector.dispose(),
    () => disposeBrowserEnvironment(),
    () => {
      assistDetails.clear()
      observedAssistDetails.clear()
    },
    () => assistHost.dispose(),
    () => managed.dispose(),
    () => review.dispose(),
    () => sendAuthorizations.dispose(),
    () => replyMonitor.dispose(),
    () => {
      if (logWindow && !logWindow.isDestroyed()) logWindow.destroy()
    },
    () => listeners.clear(),
    () => simServer.dispose(),
    () => knowledge.dispose(),
    () => localBackend.dispose(),
    () => knowledgeRepository.dispose(),
    () => host.close(),
  ])
  return {
    start: async (startOptions: { restoreAi?: boolean } = {}) => {
      await managed.init()
      if (closed) return
      scheduleReporting()
      await host.start()
      if (closed) return
      runtimeStarted = true
      // 不阻塞主窗口加载；每个记住的店铺独立打开，只在平台确认登录后恢复。
      void aiRestoreRef.current?.start(startOptions)
      knowledgeDaily.start()
      syncScheduler()
    },
    snapshot: () =>
      snapshotSchema.parse({
        ...read(),
        review: managed.canAccessWorkspace() ? review.snapshot() : emptyReview(),
        reporting: managed.canAccessWorkspace()
          ? reporting.snapshot(assistCollector.snapshot())
          : null,
      }),
    dataDirectory() {
      assertActive()
      return dataDir
    },
    knowledge() {
      assertActive()
      return knowledge
    },
    storeSync() {
      assertActive()
      return storeSync
    },
    scheduler() {
      assertActive()
      return scheduler
    },
    platformLearning() {
      assertActive()
      return learning
    },
    async openPlatformLearningSource(input: unknown) {
      const value = platformLearningOpenSourceSchema.parse(input)
      assertActive()
      if (value.workspaceId !== workspaceId) throw Error('工作区已变化')
      await learningProvider.reveal(value.storeId, value.source)
      assertActive()
    },
    platformOrders() {
      assertActive()
      return orders
    },
    receptionOperations() {
      assertActive()
      return operations
    },
    serviceRequest(
      endpoint: string,
      input?: { method?: string; body?: unknown; signal?: AbortSignal },
    ) {
      assertActive()
      return managed.serviceRequest(endpoint, input)
    },
    async execute(input: BackendCommand): Promise<BackendResult> {
      if (closed) throw new Error('本地服务已关闭')
      if (storeSync.isBusy()) throw new Error('正在跨店同步或回滚，请等待完成后再修改工作区')
      const command = commandSchema.parse(input)
      if (command.action === 'save-config' && command.screenId === 'REPLY_PACING')
        validateReplyInterval(command.values.seconds)
      if (command.action === 'save-config' && command.screenId === MANUAL_REPLY_KEYWORDS_SCREEN) {
        // 只采纳这两个字段，其他 safety 配置由 ConfigStore 的深合并保留。
        command.values = {
          keywords: normalizeManualReplyKeywords(command.values.keywords),
          expectedKeywords: normalizeManualReplyKeywords(command.values.expectedKeywords),
        }
      }
      if (command.workspaceId !== workspaceId) throw new Error('本地服务已重启，请刷新后重试')
      if (
        [
          'save-model-source',
          'managed-login',
          'managed-cancel-login',
          'managed-refresh',
          'managed-logout',
          'open-managed-admin',
        ].includes(command.action)
      )
        return managed.execute(command.action, command.values)
      const startsAi =
        ['resume-ai', 'resume-conversation', 'start-training'].includes(command.action) ||
        (command.action === 'set-ai' && command.values.enabled !== false) ||
        (command.action === 'batch' && command.values.operation !== 'disable') ||
        (command.action === 'review-reply' && command.values.approve === true)
      if (managed.snapshot().restartRequired && startsAi)
        throw new Error('模型来源或账号已改变，请重启软件；旧候选不能继续发送')
      if (startsAi && managed.snapshot().active.mode === 'managed') {
        const session = managed.snapshot().session
        if (!session.account || !['signed_in', 'offline'].includes(session.status))
          throw new Error('请先登录托管账号再使用 AI；本机店铺数据仍可查看和编辑')
      }
      if (command.action === 'clear-runtime-logs') {
        const cleared = review.clearLogs()
        return {
          status: 'ok',
          message: `已清除 ${cleared.logs} 条日志、${cleared.traces} 条调试记录及 ${cleared.replies} 条历史确认；待确认、发送中和运行中的请求已保留。`,
          data: cleared,
        }
      }
      if (command.action === 'open-runtime-logs') {
        await openLogs()
        return { status: 'ok' as const, message: '日志窗口已打开', data: {} }
      }
      if (command.action === 'open-reply-monitor') {
        await replyMonitor.open()
        return { status: 'ok', message: '回复监控已打开', data: {} }
      }
      if (command.action === 'set-store-send-mode') {
        const storeId = command.values.storeId
        const mode = command.values.mode
        if (typeof storeId !== 'string' || !read().stores.some((store) => store.id === storeId))
          throw new Error('店铺不存在，请刷新后重试')
        if (mode !== 'review' && mode !== 'auto') throw new Error('无效的发送模式')
        sendModes.set(storeId, mode)
        notifyReview()
        return {
          status: 'ok',
          message:
            mode === 'auto'
              ? '该店铺新回复将自动复核并发送；已有待审核回复仍需确认'
              : '该店铺已切换为审核发送',
          data: {},
        }
      }
      if (command.action === 'open-store-backend') return openStoreBackend(command.storeId)
      if (command.action === 'review-reply') {
        await review.decide(command.values)
        return { status: 'ok' as const, message: '确认操作已处理；以平台发送结果为准。', data: {} }
      }
      // 不允许厂商底层 SecretStore 的历史明文降级进入本工程业务入口。
      if (
        command.action === 'save-model-settings' &&
        command.values.apiKey &&
        !safeStorage.isEncryptionAvailable()
      )
        throw new Error('系统加密不可用，密钥未保存')
      if (command.action === 'list-products') {
        return {
          status: 'ok' as const,
          message: '',
          data: { ...(await productCatalog.list(command.storeId ?? '', command.values)) },
        }
      }
      if (command.action === 'set-product-codes') {
        return {
          status: 'ok' as const,
          message: '商家编码已保存，平台商品未修改。',
          data: { ...(await productCatalog.setCodes(command.storeId ?? '', command.values)) },
        }
      }
      const { workspaceId: _workspaceId, ...raw } = command
      void _workspaceId
      const result = resultSchema.parse(await aiRestore.userExecute(raw))
      // 删除店铺时同步清空本机模拟数据，避免残留顾客被下一次同名店铺复用。
      if (command.action === 'remove-store' && command.storeId) {
        knowledge.removeStore(command.storeId)
        simHub.forget(command.storeId)
        assistHost.closeStore(command.storeId)
      }
      return result
    },
    assistPlatformSnapshot() {
      return assistSnapshot()
    },
    setAssistPlatformActive(active: boolean) {
      assistCollector.setActive(active)
      if (!active) assistHost.stopCollecting()
    },
    async refreshAssistPlatform(input: RefreshAssistPlatformInput) {
      const request = refreshAssistPlatformSchema.parse(input)
      if (closed || request.workspaceId !== workspaceId || !managed.canAccessWorkspace())
        throw new Error('店铺工作区已改变，请重新打开辅助中心')
      await assistCollector.refresh(request.storeId, request.kind)
      return assistSnapshot()
    },
    async openAssistPlatformItem(input: OpenAssistPlatformItemInput) {
      const request = openAssistPlatformItemSchema.parse(input)
      if (closed || request.workspaceId !== workspaceId || !managed.canAccessWorkspace())
        throw new Error('店铺工作区已改变，请重新打开辅助中心')
      const store = assistStores().find((item) => item.id === request.storeId)
      if (!store || !['pdd-web', 'doudian-client'].includes(store.platform))
        throw new Error('此店铺尚未接入平台后台')
      if (store.platform === 'doudian-client') {
        await assistHost.open(
          { id: store.id, platform: 'doudian-client' },
          assistBackendUrl('doudian-client'),
        )
        return
      }
      if (request.id) {
        const record = assistSnapshot().stores.find(
          (item) => item.storeId === request.storeId && item.kind === request.kind,
        )
        const row = record?.items.find((item) => item.id === request.id)
        const target = assistDetails.get(`${request.storeId}:${request.kind}:${request.id}`)
        if (
          !row ||
          record?.status !== 'success' ||
          !target ||
          pddDetailId(request.kind, target) !== request.id ||
          (request.kind === 'aftersale' &&
            new URL(target).searchParams.get('orderSn') !== row.orderNo)
        )
          throw new Error('此记录的详情页面不可用，请先刷新平台列表')
        const page =
          assistHost.page(store.id) ?? assistHost.collectionContents(store.id, request.kind)
        if (!page || !isAllowedAssistUrl('pdd-web', page.getURL()))
          throw new Error('平台后台已关闭，请先刷新同步后查看详情')
        const identity: unknown = await page.executeJavaScript(
          loadFactory<{
            buildIdentityScript(options: { timeoutMs: number; refresh: boolean }): string
          }>('desk-v1/src/adapters/pdd-identity.js', 'buildIdentityScript').buildIdentityScript({
            timeoutMs: 5000,
            refresh: true,
          }),
        )
        const matches =
          identity &&
          typeof identity === 'object' &&
          Reflect.get(identity, 'authenticated') === true &&
          (store.identityId
            ? Reflect.get(identity, 'mallId') === store.identityId
            : Boolean(store.storeName) && Reflect.get(identity, 'storeName') === store.storeName)
        if (!matches) {
          assistCollector.invalidateStore(
            store.id,
            '后台登录或店铺身份已改变，请核对店铺后手动刷新',
          )
          throw new Error('后台登录或店铺身份已改变，未打开旧工单详情')
        }
        if (closed || !managed.canAccessWorkspace())
          throw new Error('店铺工作区已改变，请重新打开辅助中心')
        await assistHost.open({ id: store.id, platform: 'pdd-web' }, target)
        return
      }
      await assistHost.open(
        { id: store.id, platform: store.platform as AssistPlatform },
        assistCollectionUrl(store.platform as AssistPlatform, request.kind),
        assistSnapshot().stores.some(
          (row) =>
            row.storeId === store.id &&
            row.kind === request.kind &&
            row.status === 'login_required',
        )
          ? request.kind
          : undefined,
      )
    },
    simulatorStatus(): SimulatorStatus {
      const status = simServer.status()
      return status.running ? status : { ...status, error: status.error || simHub.persistError }
    },
    async openSimulatorPage(): Promise<SimulatorActionResult> {
      if (closed) return { ok: false, message: '本地服务已关闭，请重启桌面端' }
      const stores = simStores()
      if (!stores.length)
        return {
          ok: false,
          message: '还没有本机模拟店铺，请先在“添加店铺”里选择“本机模拟店铺”。',
        }
      const target = stores.find((store) => simHub.isOpen(store.storeId)) ?? stores[0]!
      if (!simHub.isOpen(target.storeId)) {
        // 走正常业务命令打开店铺，采集链路才会随之启动，模拟顾客消息才能进入真实会话。
        try {
          await localBackend.execute({ action: 'open-store', storeId: target.storeId })
        } catch (error) {
          const reason = error instanceof Error ? error.message : String(error)
          return { ok: false, message: `模拟店铺打开失败：${reason}` }
        }
      }
      const status = await simServer.start()
      if (!status.running)
        return { ok: false, message: status.error || '模拟顾客页启动失败，请稍后重试' }
      return {
        ok: true,
        message: `模拟顾客页已就绪（${target.storeName}）：${status.url}`,
      }
    },
    subscribe(listener: (event: BackendEvent) => void) {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    setStoreZoom(input: { workspaceId: string; storeId: string; percent: number }) {
      if (closed || input.workspaceId !== workspaceId || !managed.canAccessWorkspace())
        throw Error('工作区已变化')
      if (
        !snapshotSchema
          .parse({ ...(localBackend.snapshot() as Record<string, unknown>), workspaceId })
          .stores.some((s) => s.id === input.storeId)
      )
        throw Error('店铺不存在')
      return applyStoreZoom(platformAdapters.get(input.storeId), input.percent)
    },
    presentStore(storeId: string, visible: boolean) {
      if (
        visible &&
        !snapshotSchema
          .parse({ ...(localBackend.snapshot() as Record<string, unknown>), workspaceId })
          .stores.some((s) => s.id === storeId)
      )
        throw new Error('店铺不存在')
      host.setPresentation({ storeId, visible })
    },
    async dispose() {
      closed = true
      aiRestoreRef.current?.dispose()
      await disposer.dispose()
    },
  }
}
export type LocalRuntime = ReturnType<typeof createLocalRuntime>
