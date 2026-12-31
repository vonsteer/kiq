import { randomUUID } from 'node:crypto';
import { addAll } from '../../add-all.js';
import type { FlowJob as KiqFlowJob } from '../../add-flow.js';
import type { Kiq } from '../../kiq.js';
import type { Untyped } from '../untyped.js';
import { Job } from './job.js';
import { type JobsOptions, toAddedOptions, toKiqOptions } from './job-options.js';
import { assertKiq, assertNameAndKiq } from './queue-options.js';
import { assertSupportedKeys, type RefusingEmitter, refusingEmitter } from './unsupported.js';
import { FLOW_PRODUCER_METHODS, type FlowProducerMethod } from './unsupported-methods.js';

export interface FlowProducerOptions {
  kiq: Kiq;
  /** Has no effect. */
  prefix?: string;
  /** Has no effect. */
  skipVersionCheck?: boolean;
}

export interface FlowJob {
  name: string;
  queueName: string;
  data?: Untyped;
  /** Has no effect. */
  prefix?: string;
  opts?: JobsOptions;
  children?: FlowJob[];
}

export interface JobNode {
  job: Job;
  children?: JobNode[];
}

interface PlannedFlow {
  flow: KiqFlowJob;
  node: JobNode;
}

const FLOW_KEYS: readonly (keyof FlowJob)[] = ['name', 'queueName', 'data', 'prefix', 'opts', 'children'];

const FlowProducerBase: RefusingEmitter<FlowProducerMethod> = refusingEmitter({
  methods: FLOW_PRODUCER_METHODS,
  events: ['error'],
});

/** BullMQ's `FlowProducer` on top of `kiq.flow()`. */
export class FlowProducer extends FlowProducerBase<{ error: [error: Error] }> {
  readonly opts: FlowProducerOptions;

  constructor(opts: FlowProducerOptions) {
    super();
    assertKiq(opts);
    assertSupportedKeys({ given: opts, supported: ['kiq', 'prefix', 'skipVersionCheck'] });
    this.opts = opts;
  }

  async add(flow: FlowJob, opts: object = {}): Promise<JobNode> {
    assertSupportedKeys({ given: opts, supported: [] });
    return this.#send(planFlow({ kiq: this.opts.kiq, flow }));
  }

  /** Checks the options of every job before it adds the first. */
  async addBulk(flows: FlowJob[]): Promise<JobNode[]> {
    const { kiq } = this.opts;
    const jobs = flows.map((flow) => planFlow({ kiq, flow }));
    return addAll({ capabilities: kiq.capabilities, jobs, add: (planned) => this.#send(planned) });
  }

  async waitUntilReady(): Promise<void> {}

  /** Does nothing. The kiq and its backend stay open. */
  async close(): Promise<void> {}

  async #send({ flow, node }: PlannedFlow): Promise<JobNode> {
    await this.opts.kiq.flow(flow);
    return node;
  }
}

function planFlow({ kiq, flow }: { kiq: Kiq; flow: FlowJob }): PlannedFlow {
  assertSupportedKeys({ given: flow, supported: FLOW_KEYS });
  const { name, queueName, data, opts = {}, children } = flow;
  const source = { name: queueName, opts: { kiq } };
  assertNameAndKiq(queueName, source.opts);
  const id = opts.jobId || randomUUID();
  const job = new Job(source, { id, name, data, opts: toAddedOptions(opts) });
  const planned = children?.map((child) => planFlow({ kiq, flow: child }));
  return {
    flow: {
      task: { queue: queueName, name },
      data: data === undefined ? {} : data,
      opts: { ...toKiqOptions(opts, kiq.capabilities), jobId: id },
      ...(planned && { children: planned.map((child) => child.flow) }),
    },
    node: { job, ...(planned && { children: planned.map((child) => child.node) }) },
  };
}
