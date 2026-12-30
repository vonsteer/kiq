import type { IncomingMessage } from 'node:http';
import type { Reply } from './reply.js';

export interface Target {
  /** The path below the mount point. */
  path: string;
  /** The path in the address bar. */
  publicPath: string;
  search: string;
}

/** Finds what a request is for, or nothing if it is outside `basePath`. */
export function locate(args: { req: IncomingMessage; basePath: string | undefined }): Target | undefined {
  const { req, basePath } = args;
  const url = String(req.url);
  const path = pathOf(url);
  const publicPath = 'originalUrl' in req ? pathOf(String(req.originalUrl)) : path;
  const target = { path, publicPath, search: url.slice(path.length) };
  if (basePath === undefined) return target;
  const name = basePath.split('/').filter(Boolean).join('/');
  const base = name && `/${name}`;
  if (publicPath !== base && !publicPath.startsWith(`${base}/`)) return undefined;
  return { ...target, path: publicPath.slice(base.length) };
}

/** The page uses relative URLs, so its own address has to end in a slash. */
export function slashRedirect({ publicPath, search }: Target): Reply | undefined {
  if (publicPath.endsWith('/')) return undefined;
  const name = publicPath.slice(publicPath.lastIndexOf('/') + 1);
  return { status: 302, headers: { Location: `./${name}/${search}` }, body: '' };
}

/** Other sites can't send the header without a CORS preflight, which the dashboard never allows. */
export function isFromPage({ headers }: IncomingMessage): boolean {
  if (headers['x-kiq-dashboard'] !== '1') return false;
  const site = headers['sec-fetch-site'];
  if (site !== undefined) return site === 'same-origin';
  const { origin, host } = headers;
  return origin === `http://${host}` || origin === `https://${host}`;
}

function pathOf(url: string): string {
  return url.replace(/\?.*$/s, '');
}
