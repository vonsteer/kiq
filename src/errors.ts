/** Thrown when kiq or the backend can't do what an option or method asks for. */
export class KiqUnsupportedError extends Error {
  readonly code = 'KIQ_UNSUPPORTED';
  override readonly name = 'KiqUnsupportedError';
  readonly option: string;

  constructor({ option, by }: { option: string; by: string }) {
    super(`${option} is not supported by ${by}`);
    this.option = option;
  }
}

/** Thrown when a handler or a wait for a result runs out of time. */
export class KiqTimeoutError extends Error {
  readonly code = 'KIQ_TIMEOUT';
  override readonly name = 'KiqTimeoutError';
}

/** Thrown when a payload is over the backend's limit and there is no payload store. */
export class KiqPayloadTooLargeError extends Error {
  readonly code = 'KIQ_PAYLOAD_TOO_LARGE';
  override readonly name = 'KiqPayloadTooLargeError';

  constructor({ bytes, limit }: { bytes: number; limit: number }) {
    super(`payload is ${bytes} bytes and the limit is ${limit}, configure a payloadStore to send it`);
  }
}

/** Thrown when a stored job can't be decoded. */
export class KiqCorruptJobError extends Error {
  readonly code = 'KIQ_CORRUPT_JOB';
  override readonly name = 'KiqCorruptJobError';
}

/** Thrown by `handle.result()` when the job failed or no longer exists. */
export class KiqJobFailedError extends Error {
  readonly code = 'KIQ_JOB_FAILED';
  override readonly name = 'KiqJobFailedError';
}

/** Throw this from a handler to fail the job at once, with no retries. */
export class UnrecoverableError extends Error {
  readonly code = 'KIQ_UNRECOVERABLE';
  override readonly name = 'UnrecoverableError';
}
