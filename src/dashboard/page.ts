import { createHash } from 'node:crypto';
import script from './page.client.js';
import style from './page.css';
import html from './page.html';
import type { Reply } from './reply.js';

/** Puts the page together, with a policy that runs only its own script and style. */
export function createPage(): { reply: Reply; contentSecurityPolicy: string } {
  const body = html
    .replace('</style>', () => `${style}</style>`)
    .replace('</script>', () => `${script}</script>`);
  return {
    reply: { status: 200, headers: { 'Content-Type': 'text/html; charset=utf-8' }, body },
    contentSecurityPolicy: [
      "default-src 'none'",
      `script-src ${sourceHash(script)}`,
      `style-src ${sourceHash(style)}`,
      "connect-src 'self'",
      'img-src data:',
      "base-uri 'none'",
      "form-action 'none'",
      "frame-ancestors 'none'",
    ].join('; '),
  };
}

function sourceHash(text: string): string {
  return `'sha256-${createHash('sha256').update(text).digest('base64')}'`;
}
