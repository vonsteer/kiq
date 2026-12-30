---
"@vonsteer/kiq": patch
---

A job whose lease ends while its payload is still loading no longer starts its handler. A processor of `@vonsteer/kiq/nestjs/bull` that can't start now reports its error once instead of twice.
