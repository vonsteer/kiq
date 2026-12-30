# Schedules

```ts
const report = kiq.task('report', async () => {
  await sendReport();
});

kiq.schedule(report, undefined, { name: 'daily-report', cron: '0 8 * * *', tz: 'America/Mexico_City' });
kiq.schedule(report, undefined, { name: 'frequent-report', every: 60_000 });
```

The second argument is the data of each job. `every` runs at multiples of that many ms, so all processes agree on the time.

Schedules live in your code, not in the storage. Add them in every worker process: they create one job per slot between them. No process has to be the leader.

A process that runs a worker also runs its schedules. If you want them in a process without a worker, call `kiq.startScheduler()`.

## Stop a schedule

Delete it from your code and deploy. At most one job that was already queued still runs.

To stop one while the process runs, call `kiq.unschedule('daily-report')` in every process that has it.
