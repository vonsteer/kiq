/** Stands in for a real HTTP client: the first request to every URL fails. */
export class HttpClient {
  readonly #seen: Set<string> = new Set();

  async post(url: string, _body: unknown): Promise<number> {
    if (this.#seen.has(url)) return 200;
    this.#seen.add(url);
    return 503;
  }
}
