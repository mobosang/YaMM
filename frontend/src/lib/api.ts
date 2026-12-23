export async function api<T = any>(
  path: string,
  init?: RequestInit & { timeoutMs?: number; onHeaders?: (headers: Headers) => void }
): Promise<T> {
  const { timeoutMs = 15000, signal: externalSignal, onHeaders, ...rest } = init || {};
  const controller = new AbortController();
  const timer = timeoutMs > 0 ? window.setTimeout(() => controller.abort(), timeoutMs) : undefined;
  const abort = () => controller.abort();
  if (externalSignal) {
    if (externalSignal.aborted) controller.abort();
    else externalSignal.addEventListener("abort", abort, { once: true });
  }
  let text = "";
  try {
    const res = await fetch(path, {
      ...rest,
      signal: controller.signal,
      headers: {
        "Content-Type": "application/json",
        "X-Sbtg-Client": "web",
        ...(rest.headers || {}),
      },
    });
    text = await res.text();
    let data: any = {};
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = { detail: text };
      }
    }
    if (!res.ok) {
      const msg =
        typeof data?.detail === "string"
          ? data.detail
          : Array.isArray(data?.detail)
            ? data.detail.map((e: any) => e?.msg || JSON.stringify(e)).join("; ")
            : res.statusText || `HTTP ${res.status}`;
      throw Object.assign(new Error(msg), { status: res.status });
    }
    onHeaders?.(res.headers);
    return data as T;
  } catch (err: any) {
    if (err?.name === "AbortError") {
      throw new Error("请求超时，请检查网络连接");
    }
    throw err;
  } finally {
    externalSignal?.removeEventListener("abort", abort);
    if (timer !== undefined) window.clearTimeout(timer);
  }
}

export function fmtTime(ts?: number | null): string {
  if (!ts) return "—";
  const d = new Date(ts > 1e12 ? ts : ts * 1000);
  return d.toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function fmtBytes(bytes?: number | null): string {
  if (bytes == null || isNaN(bytes)) return "—";
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let val = bytes;
  let i = 0;
  while (val >= 1000 && i < units.length - 1) {
    val /= 1000;
    i++;
  }
  return `${val >= 100 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[i]}`;
}
