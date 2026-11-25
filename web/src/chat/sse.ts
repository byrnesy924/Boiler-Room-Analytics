// Server-Sent Events parser. The browser's EventSource only does GET, and the chat is a POST,
// so we read the fetch body ourselves. Network chunks split anywhere (mid-line, mid-character),
// so this keeps the unfinished tail and only emits complete events.
// Spec: https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation

export type SseMessage = { event: string; data: string };

export function createSseParser(onMessage: (message: SseMessage) => void) {
  let buffer = '';
  let event = '';
  let data: string[] = [];

  const line = (text: string) => {
    if (text === '') {
      // A blank line ends the event. Comments-only blocks (": ping") have no data: skip them.
      if (data.length > 0) onMessage({ event: event || 'message', data: data.join('\n') });
      event = '';
      data = [];
      return;
    }
    if (text.startsWith(':')) return; // comment / keep-alive
    const colon = text.indexOf(':');
    const field = colon === -1 ? text : text.slice(0, colon);
    let value = colon === -1 ? '' : text.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);
    if (field === 'event') event = value;
    else if (field === 'data') data.push(value);
    // `id` and `retry` are unused: the contract has no resume.
  };

  return {
    push(chunk: string) {
      buffer += chunk;
      // Lines end in \n, \r\n or \r. A trailing \r may be half of \r\n: keep it for next time.
      const parts = buffer.split(/\r\n|\n|\r(?!$)/);
      buffer = parts.pop() ?? '';
      for (const part of parts) line(part);
    },
    /** End of stream: a final event without its blank line is dropped, as the spec says. */
    end() {
      buffer = '';
      event = '';
      data = [];
    },
  };
}
