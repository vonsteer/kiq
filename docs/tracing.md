# Tracing

`job.meta` travels from the producer to the worker. This middleware uses it to put both in one OpenTelemetry trace:

```ts
import { context, propagation, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import type { Middleware } from '@vonsteer/kiq';

const tracer = trace.getTracer('kiq');

export const tracing: Middleware = {
  async send(job, next) {
    const headers: Record<string, string> = {};
    propagation.inject(context.active(), headers);
    job.meta = { ...job.meta, ...headers };
    return next();
  },

  async run(job, ctx, next) {
    const parent = propagation.extract(context.active(), job.meta);
    const options = {
      kind: SpanKind.CONSUMER,
      attributes: { 'messaging.destination.name': job.queue, 'kiq.attempt': ctx.attempt },
    };
    return tracer.startActiveSpan(`${job.name} run`, options, parent, async (span) => {
      try {
        return await next();
      } catch (error) {
        span.setStatus({ code: SpanStatusCode.ERROR });
        throw error;
      } finally {
        span.end();
      }
    });
  },
};
```

```ts
const kiq = createKiq({ backend, middleware: [tracing] });
```

Don't add `job.data` to spans or logs if it can hold personal data, card numbers or credentials.
