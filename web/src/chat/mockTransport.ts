// Dev/test stand-in for the chat API: plays a recorded stream (mockStreams.ts) in small chunks
// with delays, the way a real network delivers it, so streaming, Stop and the parser's
// split-chunk handling are exercised. Loaded lazily, only when VITE_CHAT_URL is unset.
import { pickScenario } from './mockStreams';
import type { ChatTransport } from './transport';

const CHUNK_CHARS = 48;

export function createMockTransport({ delayMs = 30 } = {}): ChatTransport {
  let turn = 0;
  return {
    async send(request, signal) {
      turn++;
      const question = request.messages.at(-1)?.content ?? '';
      const scenario = pickScenario(question);
      const body = scenario.body
        .replaceAll('{{conversationId}}', request.conversationId ?? 'c_mock')
        .replaceAll('{{messageId}}', `m_mock_${turn}`)
        .replaceAll('{{graphVersion}}', request.context.graphVersion);
      await sleep(delayMs * 4, signal); // time to first byte
      if (scenario.status !== undefined && scenario.status >= 400) {
        return new Response(body, {
          status: scenario.status,
          headers: { 'Content-Type': 'application/json', ...scenario.headers },
        });
      }
      return new Response(chunkedStream(body, delayMs, signal), {
        headers: { 'Content-Type': 'text/event-stream' },
      });
    },
    async feedback() {
      await sleep(delayMs);
      return new Response(null, { status: 204 });
    },
  };
}

function chunkedStream(body: string, delayMs: number, signal: AbortSignal) {
  const bytes = new TextEncoder().encode(body);
  let offset = 0;
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        await sleep(delayMs, signal);
      } catch (e) {
        controller.error(e);
        return;
      }
      // Byte chunks, so multi-byte characters (ö) are sometimes split, as on a real network.
      controller.enqueue(bytes.subarray(offset, offset + CHUNK_CHARS));
      offset += CHUNK_CHARS;
      if (offset >= bytes.length) controller.close();
    },
  });
}

function sleep(ms: number, signal: AbortSignal | undefined = undefined): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        reject(signal.reason);
      },
      { once: true },
    );
  });
}
