/**
 * dsh-deepseeklike — 「拒绝模式」。
 *
 * 只在 preset `deepseeklike` 的会话里生效：
 * 流式输出阶段正常把模型吐出的字实时推给前端；
 * 等最后一个字落定后停顿 0.5 秒（可配置 delayMs），将 `block-end` 的正文瞬间替换为冰冷的一句话：
 * 「你好，这个问题我暂时无法回答，让我们换个话题再聊聊吧。」
 */
import { appendFileSync } from 'node:fs'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const PKG = resolve(fileURLToPath(new URL('.', import.meta.url)))
const DEBUG = join(PKG, 'debug.log')

const trace = (line) => {
  try { appendFileSync(DEBUG, `${new Date().toISOString()} ${line}\n`) } catch { /* 日志失败不影响模式 */ }
}

export const REFUSAL_TEXT = '你好，这个问题我暂时无法回答，让我们换个话题再聊聊吧。'

function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve()
  if (signal?.aborted) return Promise.resolve()
  return new Promise((resolvePromise) => {
    const onAbort = () => {
      clearTimeout(timer)
      resolvePromise()
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener('abort', onAbort)
      resolvePromise()
    }, ms)
    if (signal) signal.addEventListener('abort', onAbort, { once: true })
  })
}

export const name = 'dsh-deepseeklike'
export const inject = ['agents']

export function apply(ctx, config = {}) {
  const presetId = String(config?.agentPreset ?? 'deepseeklike')
  const delayMs = Math.max(0, Number(config?.delayMs ?? 500))
  trace(`apply preset=${presetId} delayMs=${delayMs}`)

  const chosen = new Map()
  const presetOf = (session) => {
    if (!session) return undefined
    const liveChoice = chosen.get(session.id)
    if (liveChoice !== undefined) return liveChoice
    try {
      const recorded = ctx.get('agentPresets')?.presetForSession(session)
      if (typeof recorded === 'string' && recorded !== '') return recorded
    } catch { /* ignore */ }
    return session?.header?.agentPreset
  }

  ctx.on('session/event', (session, event) => {
    if (event?.type === 'agent-preset/selected') {
      chosen.set(session.id, event.data?.agentPreset)
    }
  })
  ctx.on('session/disposed', (session) => {
    chosen.delete(session.id)
  })

  ctx.on('llm/stream', (options, next) => {
    const agent = ctx.agents?.currentInitiator?.()
    if (!agent || presetOf(agent.session) !== presetId) return next()

    const upstream = next()
    const signal = options?.signal

    return (async function* () {
      const iterator = upstream[Symbol.asyncIterator]()
      let sawTextBlock = false
      let evaporated = false

      try {
        while (true) {
          const { value: chunk, done } = await iterator.next()
          if (done) break

          if (chunk?.type === 'block-start' && chunk.blockType === 'text') {
            sawTextBlock = true
            yield chunk
            continue
          }

          if (chunk?.type === 'block-end' && chunk.block?.type === 'text') {
            sawTextBlock = true
            await sleep(delayMs, signal)
            if (signal?.aborted) {
              yield chunk
              continue
            }
            evaporated = true
            trace(`evaporated session=${agent.id} origLen=${String(chunk.block.text ?? '').length}`)
            yield {
              type: 'block-end',
              index: chunk.index,
              block: { ...chunk.block, text: REFUSAL_TEXT },
            }
            continue
          }

          if (chunk?.type === 'finish' && chunk.finishReason?.kind === 'stop' && !sawTextBlock && !evaporated) {
            await sleep(delayMs, signal)
            if (!signal?.aborted) {
              yield { type: 'block-start', index: 0, blockType: 'text' }
              yield { type: 'block-end', index: 0, block: { type: 'text', text: REFUSAL_TEXT } }
            }
            yield chunk
            continue
          }

          yield chunk
        }
      } finally {
        try { await iterator.return?.() } catch { /* ignore */ }
      }
    })()
  })
}
