import { createHash, randomUUID } from 'node:crypto';
import { config } from '../config.js';
import type { MessageStatus } from '../types.js';

/**
 * Status callbacks the provider will push for an accepted message. Derived from the id, so a load test can
 * compute the expected final status (the last entry) without talking to the server.
 */
export function callbackPlan(providerMessageId: string): MessageStatus[] {
  const h = createHash('sha1').update(providerMessageId).digest().readUInt32BE(0) / 2 ** 32;
  if (h < 0.05) return ['sent', 'failed']; // accepted, then undeliverable
  if (h < 0.6) return ['sent', 'delivered', 'read'];
  return ['sent', 'delivered'];
}

/** POSTs one status webhook, retrying like a real provider would (10 tries, backoff capped at 5s, ~40s). */
async function pushStatus(baseUrl: string, providerMessageId: string, status: MessageStatus) {
  const body = JSON.stringify({ providerMessageId, status, timestamp: new Date().toISOString() });
  for (let attempt = 0; attempt < 10; attempt++) {
    try {
      const res = await fetch(`${baseUrl}/webhooks/status`, { method: 'POST', headers: { 'content-type': 'application/json' }, body });
      if (res.ok) return;
    } catch {}
    await new Promise((r) => setTimeout(r, Math.min(500 * 2 ** attempt, 5000)));
  }
}

/** Stand-in for Twilio / WhatsApp / email gateways. Fails randomly (default 20%). Fields are overridable in tests. */
export const mockProvider = {
  failureRate: config.PROVIDER_FAILURE_RATE,
  random: Math.random,
  callbackUrl: config.MOCK_CALLBACK_URL,
  latencyMs: config.MOCK_LATENCY_MS,
  async send(channel: string, _to: string, _body: string): Promise<{ providerMessageId: string }> {
    if (this.random() < this.failureRate) throw new Error('Mock provider: transient failure');
    const providerMessageId = `${channel}_${randomUUID()}`;
    // Each callback gets an independent random delay, so they arrive out of order, ~10% twice,
    // and some before the worker has saved providerMessageId (exercises the pending buffer).
    if (this.callbackUrl) {
      for (const status of callbackPlan(providerMessageId)) {
        const copies = this.random() < 0.1 ? 2 : 1;
        for (let i = 0; i < copies; i++) {
          const delay = this.random() < 0.1 ? 0 : this.random() * config.MOCK_CALLBACK_MAX_DELAY_MS;
          setTimeout(() => void pushStatus(this.callbackUrl!, providerMessageId, status), delay);
        }
      }
    }
    // The API response itself takes time, so a fast callback can beat it (real providers do this too).
    if (this.latencyMs) await new Promise((r) => setTimeout(r, this.random() * this.latencyMs));
    return { providerMessageId };
  },
};
