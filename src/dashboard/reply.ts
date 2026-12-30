export interface Reply {
  status: number;
  headers: Record<string, string>;
  body: string;
}

export function json(value: object): Reply {
  return { status: 200, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(value) };
}

export function problem(args: { status: number; error: string; headers?: Record<string, string> }): Reply {
  const { status, error, headers } = args;
  const reply = json({ error });
  return { ...reply, status, headers: { ...reply.headers, ...headers } };
}

export function wrongMethod(allowed: string): Reply {
  return problem({ status: 405, error: `use ${allowed}`, headers: { Allow: allowed } });
}
