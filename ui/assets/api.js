// 控制台 API 客户端：同源 /api，统一解析 {ok, data, error}。
// 写请求的 JSON 请求体必须带 Content-Type: application/json（服务端 server/console/guard.py
// 按它挡掉跨站表单 / text/plain）；原始字节上传走 api.upload（PUT）。
export class ApiError extends Error {
  constructor(message, { code = "Error", status = 0, ...details } = {}) {
    super(message);
    this.name = "ApiError";
    this.code = code;
    this.status = status;
    // 后端 error 里的附加字段（例如 ServiceNotRunning 的 service/label/port）
    Object.assign(this, details);
  }
}

async function request(path, { method = "GET", body, headers, raw = false } = {}) {
  const options = { method, headers: { ...(headers || {}) } };
  if (body !== undefined) {
    if (body instanceof Blob || body instanceof ArrayBuffer || body instanceof Uint8Array) {
      options.body = body;
    } else {
      options.headers["Content-Type"] = "application/json";
      options.body = JSON.stringify(body);
    }
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch (err) {
    throw new ApiError(`无法连接控制台服务：${err.message}`, { code: "NetworkError" });
  }
  if (raw) {
    if (!response.ok) throw new ApiError(`请求失败（HTTP ${response.status}）`, { status: response.status });
    return response;
  }
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { payload = null; }
  if (!response.ok || !payload || payload.ok === false) {
    const error = payload && payload.error ? payload.error : {};
    const { message: errorMessage, code = "Error", ...details } = error;
    throw new ApiError(
      errorMessage || text || `请求失败（HTTP ${response.status}）`,
      { code, status: response.status, ...details });
  }
  return payload.data;
}

export const api = {
  get: (path) => request(path),
  post: (path, body) => request(path, { method: "POST", body: body || {} }),
  put: (path, body) => request(path, { method: "PUT", body: body || {} }),
  patch: (path, body) => request(path, { method: "PATCH", body: body || {} }),
  del: (path, body) => request(path, { method: "DELETE", body }),
  upload: (path, blob, contentType) => request(path, {
    method: "PUT",
    body: blob,
    headers: contentType ? { "Content-Type": contentType } : {},
  }),
  raw: (path) => request(path, { raw: true }),
  url: (path) => path,
};

export function qs(params) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params || {})) {
    if (value === undefined || value === null || value === "") continue;
    search.set(key, String(value));
  }
  const text = search.toString();
  return text ? `?${text}` : "";
}

export function s3ObjectUrl(bucket, key, download = false) {
  const params = { key };
  if (download) params.download = "1";
  return `/api/s3/buckets/${encodeURIComponent(bucket)}/object${qs(params)}`;
}
