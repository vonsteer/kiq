import type { Lease } from '../../types.js';

export async function keepLeases(collect: (leases: Lease[]) => Promise<void>): Promise<Lease[]> {
  const leases: Lease[] = [];
  try {
    await collect(leases);
  } catch (error) {
    if (leases.length === 0) throw error;
  }
  return leases;
}

export async function collectLeases(args: { into: Lease[]; claims: Promise<Lease | null>[] }): Promise<void> {
  const settled = await Promise.allSettled(args.claims);
  for (const claim of settled) {
    if (claim.status === 'fulfilled' && claim.value) args.into.push(claim.value);
  }
  const failed = settled.find((claim) => claim.status === 'rejected');
  if (failed) throw failed.reason;
}
