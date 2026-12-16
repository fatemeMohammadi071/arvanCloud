// Reads a Server-Sent Events (SSE) stream, the format in which the chat server sends a reply piece by piece.

/** One event of the stream: its type (message, unless the server names another) and its data. */
export type SseEvent = { event: string; data: string };

/**
 * Reads the stream and calls onEvent for every event, in order. Returns when the data [DONE]
 * arrives, which is not passed to onEvent, or when the stream ends.
 */
export async function readSse(
  body: ReadableStream<Uint8Array>,
  onEvent: (event: SseEvent) => void,
): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  let event = "message";
  let data: string[] = [];
  const processLine = (line: string): void => {
    if (line === "") {
      if (data.length > 0) onEvent({ event, data: data.join("\n") });
      event = "message";
      data = [];
      return;
    }
    if (line.startsWith(":")) return;

    const colon = line.indexOf(":");
    const field = colon < 0 ? line : line.slice(0, colon);
    let value = colon < 0 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);

    if (field === "data") {
      if (value === "[DONE]") throw DONE;
      data.push(value);
    } else if (field === "event") {
      event = value;
    }
  };
  let streamEnded = false;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) streamEnded = true;
      const text = pending + decoder.decode(value, { stream: !done });
      pending = "";
      let start = 0;
      for (let i = 0; i < text.length; i++) {
        const ch = text[i];
        if (ch !== "\r" && ch !== "\n") continue;
        if (ch === "\r" && i === text.length - 1 && !done) {
          pending = text.slice(start);
          break;
        }
        try {
          processLine(text.slice(start, i));
        } catch (error) {
          if (error === DONE) return;
          throw error;
        }
        if (ch === "\r" && text[i + 1] === "\n") i++;
        start = i + 1;
      }
      if (pending === "") pending = text.slice(start);
      if (done) return;
    }
  } finally {
    if (!streamEnded) await reader.cancel().catch(() => undefined);
  }
}

const DONE = Symbol("DONE");
