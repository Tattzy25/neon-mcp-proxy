import { Hono } from "hono";
import { cors } from "hono/cors";

const app = new Hono();

const NEON_MCP_URL = "https://mcp.neon.tech/mcp";

const NEON_API_KEY = Bun.env.NEON_API_KEY;
const NEON_BRANCH_ID = Bun.env.NEON_BRANCH_ID;
const NEON_PROJECT_ID = Bun.env.NEON_PROJECT_ID;
const NEON_DATABASE_NAME = Bun.env.NEON_DATABASE_NAME;

/**
 * Set these to your real schema.
 * You can hardcode them here or set them in Railway env vars.
 */
const TABLE_NAME = Bun.env.EMBED_TABLE_NAME ?? "your_table_name";
const USER_ID_COLUMN = Bun.env.USER_ID_COLUMN ?? "user_id";
const GEN_ID_COLUMN = Bun.env.GEN_ID_COLUMN ?? "gen_id";
const EMBED_COLUMN = Bun.env.EMBED_COLUMN ?? "embed_code_data";
const ORDER_COLUMN = Bun.env.ORDER_COLUMN ?? "created_at";

const TOOL_NAME = "get_latest_embed_code";

type JsonRpcId = string | number | null;

interface MCPRequest {
  jsonrpc: "2.0";
  id?: JsonRpcId;
  method: string;
  params?: Record<string, unknown>;
}

interface MCPResponse {
  jsonrpc: "2.0";
  id: JsonRpcId;
  result?: unknown;
  error?: {
    code: number;
    message: string;
    data?: unknown;
  };
}

interface ToolArgs {
  userId: string;
  genId: string;
}

app.use(
  "*",
  cors({
    origin: "*",
    allowMethods: ["GET", "POST", "DELETE", "OPTIONS"],
    allowHeaders: ["Content-Type", "Accept", "Mcp-Session-Id"],
    exposeHeaders: ["Mcp-Session-Id"],
  })
);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseJsonSafe(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function makeSuccess(id: JsonRpcId, result: unknown): MCPResponse {
  return {
    jsonrpc: "2.0",
    id,
    result,
  };
}

function makeError(
  id: JsonRpcId,
  code: number,
  message: string,
  data?: unknown
): MCPResponse {
  return {
    jsonrpc: "2.0",
    id,
    error: {
      code,
      message,
      ...(typeof data === "undefined" ? {} : { data }),
    },
  };
}

function makeToolResult(data: unknown) {
  return {
    content: [
      {
        type: "text",
        text: JSON.stringify(data),
      },
    ],
    structuredContent: data,
    isError: false,
  };
}

function makeToolError(message: string, data?: unknown) {
  const payload =
    typeof data === "undefined"
      ? { ok: false, error: message }
      : { ok: false, error: message, data };

  return {
    content: [
      {
        type: "text",
        text: JSON.stringify(payload),
      },
    ],
    structuredContent: payload,
    isError: true,
  };
}

function escapeSqlLiteral(value: string): string {
  return value.replaceAll("'", "''");
}

function quoteIdentifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) {
    throw new Error(`Invalid SQL identifier: ${value}`);
  }
  return `"${value}"`;
}

function quoteQualifiedTableName(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/.test(value)) {
    throw new Error(`Invalid table name: ${value}`);
  }

  return value
    .split(".")
    .map((part) => `"${part}"`)
    .join(".");
}

function isValidUserId(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0 && value.length <= 128;
}

function isValidGenId(value: unknown): value is string {
  return typeof value === "string" && /^[A-Za-z0-9]{10}$/.test(value);
}

function parseToolArgs(rawArgs: unknown): ToolArgs | null {
  let args: unknown = rawArgs;

  if (typeof rawArgs === "string") {
    args = parseJsonSafe(rawArgs);
  }

  if (!isRecord(args)) return null;

  const userId = args.userId;
  const genId = args.genId;

  if (!isValidUserId(userId) || !isValidGenId(genId)) {
    return null;
  }

  return {
    userId: userId.trim(),
    genId: genId.trim(),
  };
}

function buildLatestEmbedSql(args: ToolArgs): string {
  const table = quoteQualifiedTableName(TABLE_NAME);
  const userCol = quoteIdentifier(USER_ID_COLUMN);
  const genCol = quoteIdentifier(GEN_ID_COLUMN);
  const embedCol = quoteIdentifier(EMBED_COLUMN);
  const orderCol = quoteIdentifier(ORDER_COLUMN);

  const userId = escapeSqlLiteral(args.userId);
  const genId = escapeSqlLiteral(args.genId);

  return `
    SELECT ${embedCol} AS "embedCodeData"
    FROM ${table}
    WHERE ${userCol} = '${userId}'
      AND ${genCol} = '${genId}'
    ORDER BY ${orderCol} DESC
    LIMIT 1
  `.trim();
}

async function callNeonRunSql(sql: string): Promise<unknown> {
  if (!NEON_API_KEY || !NEON_BRANCH_ID || !NEON_PROJECT_ID || !NEON_DATABASE_NAME) {
    throw new Error("Missing one or more Neon env vars");
  }

  const upstreamBody = {
    jsonrpc: "2.0",
    id: `run-sql-${Date.now()}`,
    method: "tools/call",
    params: {
      name: "run_sql",
      arguments: {
        sql,
        projectId: NEON_PROJECT_ID,
        branchId: NEON_BRANCH_ID,
        databaseName: NEON_DATABASE_NAME,
      },
    },
  };

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);

  try {
    const neonResponse = await fetch(NEON_MCP_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${NEON_API_KEY}`,
      },
      body: JSON.stringify(upstreamBody),
      signal: controller.signal,
    });

    const text = await neonResponse.text();
    const parsed = text ? parseJsonSafe(text) : null;

    if (!neonResponse.ok) {
      throw new Error(`Neon MCP HTTP ${neonResponse.status}: ${text}`);
    }

    if (isRecord(parsed) && isRecord(parsed.error)) {
      const message =
        typeof parsed.error.message === "string"
          ? parsed.error.message
          : "Neon MCP error";
      throw new Error(message);
    }

    if (isRecord(parsed) && "result" in parsed) {
      return parsed.result;
    }

    return parsed;
  } finally {
    clearTimeout(timeout);
  }
}

function extractRows(result: unknown): Record<string, unknown>[] {
  if (Array.isArray(result)) {
    return result.filter(isRecord);
  }

  if (!isRecord(result)) {
    return [];
  }

  if (Array.isArray(result.rows)) {
    return result.rows.filter(isRecord);
  }

  if (Array.isArray(result.records)) {
    return result.records.filter(isRecord);
  }

  if (isRecord(result.data)) {
    if (Array.isArray(result.data.rows)) {
      return result.data.rows.filter(isRecord);
    }

    if (Array.isArray(result.data.records)) {
      return result.data.records.filter(isRecord);
    }
  }

  if (Array.isArray(result.content)) {
    for (const item of result.content) {
      if (!isRecord(item)) continue;

      if (Array.isArray(item.rows)) {
        return item.rows.filter(isRecord);
      }

      if (typeof item.text === "string") {
        const parsed = parseJsonSafe(item.text);
        const nestedRows = extractRows(parsed);
        if (nestedRows.length > 0) return nestedRows;
      }
    }
  }

  return [];
}

const toolDefinition = {
  name: TOOL_NAME,
  title: "Get Latest Embed Code",
  description:
    "Return embed code data for the latest row matching userId and genId.",
  annotations: {
    title: "Get Latest Embed Code",
    readOnlyHint: true,
    destructiveHint: false,
    idempotentHint: true,
  },
  inputSchema: {
    type: "object",
    properties: {
      userId: {
        type: "string",
        description: "User ID to match",
      },
      genId: {
        type: "string",
        description: "10-character generation ID",
        pattern: "^[A-Za-z0-9]{10}$",
      },
    },
    required: ["userId", "genId"],
    additionalProperties: false,
  },
  outputSchema: {
    type: "object",
    properties: {
      ok: { type: "boolean" },
      found: { type: "boolean" },
      userId: { type: "string" },
      genId: { type: "string" },
      embedCodeData: {},
      row: {
        type: ["object", "null"],
      },
    },
    required: ["ok", "found", "userId", "genId", "embedCodeData", "row"],
    additionalProperties: false,
  },
};

async function handleMcpRequest(request: MCPRequest): Promise<MCPResponse | null> {
  if (!isRecord(request) || request.jsonrpc !== "2.0" || typeof request.method !== "string") {
    return makeError(null, -32600, "Invalid Request");
  }

  const hasId = typeof request.id !== "undefined";
  const id = hasId ? request.id ?? null : null;

  if (request.method === "initialize") {
    const params = isRecord(request.params) ? request.params : {};
    const clientProtocolVersion =
      typeof params.protocolVersion === "string"
        ? params.protocolVersion
        : "2024-11-05";

    return makeSuccess(id, {
      protocolVersion: clientProtocolVersion,
      capabilities: {
        tools: {
          listChanged: false,
        },
      },
      serverInfo: {
        name: "neon-embed-mcp",
        version: "1.0.0",
      },
      instructions:
        "Use the get_latest_embed_code tool with userId and genId. This server does not expose raw SQL.",
    });
  }

  if (request.method === "notifications/initialized") {
    if (!hasId) return null;
    return makeSuccess(id, {});
  }

  if (request.method === "ping") {
    if (!hasId) return null;
    return makeSuccess(id, {});
  }

  if (request.method === "tools/list") {
    if (!hasId) return null;
    return makeSuccess(id, {
      tools: [toolDefinition],
    });
  }

  if (request.method === "tools/call") {
    if (!hasId) {
      return null;
    }

    const params = isRecord(request.params) ? request.params : {};
    const name = params.name;
    const rawArgs = params.arguments;

    if (name !== TOOL_NAME) {
      return makeError(id, -32602, `Unknown tool: ${String(name)}`);
    }

    const args = parseToolArgs(rawArgs);

    if (!args) {
      return makeSuccess(
        id,
        makeToolError(
          "Invalid arguments. Expected { userId: string, genId: 10-character alphanumeric string }"
        )
      );
    }

    try {
      const sql = buildLatestEmbedSql(args);
      const neonResult = await callNeonRunSql(sql);
      const rows = extractRows(neonResult);
      const row = rows[0] ?? null;

      const payload = {
        ok: true,
        found: !!row,
        userId: args.userId,
        genId: args.genId,
        embedCodeData: row ? row.embedCodeData ?? null : null,
        row,
      };

      return makeSuccess(id, makeToolResult(payload));
    } catch (error) {
      return makeSuccess(
        id,
        makeToolError(error instanceof Error ? error.message : "Unknown tool error")
      );
    }
  }

  if (!hasId) return null;
  return makeError(id, -32601, `Method not found: ${request.method}`);
}

app.get("/health", (c) => {
  return c.json({
    ok: true,
    server: "neon-embed-mcp",
    env: {
      hasNeonApiKey: !!NEON_API_KEY,
      hasNeonBranchId: !!NEON_BRANCH_ID,
      hasNeonProjectId: !!NEON_PROJECT_ID,
      hasNeonDatabaseName: !!NEON_DATABASE_NAME,
    },
    schema: {
      tableName: TABLE_NAME,
      userIdColumn: USER_ID_COLUMN,
      genIdColumn: GEN_ID_COLUMN,
      embedColumn: EMBED_COLUMN,
      orderColumn: ORDER_COLUMN,
    },
  });
});

app.get("/mcp", (c) => {
  return c.json(
    {
      ok: false,
      message: "Use POST /mcp with JSON-RPC MCP requests.",
    },
    405
  );
});

app.delete("/mcp", (c) => {
  return c.body(null, 204);
});

app.post("/mcp", async (c) => {
  try {
    const raw = await c.req.text();

    if (!raw) {
      return c.json(makeError(null, -32700, "Parse error: empty body"), 400);
    }

    const parsed = parseJsonSafe(raw);

    if (Array.isArray(parsed)) {
      return c.json(makeError(null, -32600, "Batch requests are not supported"), 400);
    }

    if (!isRecord(parsed)) {
      return c.json(makeError(null, -32600, "Invalid Request"), 400);
    }

    const response = await handleMcpRequest(parsed as MCPRequest);

    if (response === null) {
      return c.body(null, 204);
    }

    return c.json(response);
  } catch (error) {
    return c.json(
      makeError(
        null,
        -32000,
        error instanceof Error ? error.message : "Internal error"
      ),
      500
    );
  }
});

export default app;