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
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    const lines = (pending + decoder.decode(value, { stream: true })).split("\n");
    pending = lines.pop() ?? "";
    for (const line of lines) {
      if (line === "") {
        if (data.length > 0) onEvent({ event, data: data.join("\n") });
        event = "message";
        data = [];
        continue;
      }
      if (line.startsWith(":")) continue;

      const colon = line.indexOf(":");
      const field = colon < 0 ? line : line.slice(0, colon);
      let value = colon < 0 ? "" : line.slice(colon + 1);
      if (value.startsWith(" ")) value = value.slice(1);

      if (field === "data") {
        if (value === "[DONE]") return;
        data.push(value);
      } else if (field === "event") {
        event = value;
      }
    }
  }
}
