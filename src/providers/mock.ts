import { randomUUID } from 'node:crypto';
import { config } from '../config.js';

/** Stand-in for Twilio / WhatsApp / email gateways. Fails randomly (default 20%). Fields are overridable in tests. */
export const mockProvider = {
  failureRate: config.PROVIDER_FAILURE_RATE,
  random: Math.random,
  async send(channel: string, _to: string, _body: string): Promise<{ providerMessageId: string }> {
    if (this.random() < this.failureRate) throw new Error('Mock provider: transient failure');
    return { providerMessageId: `${channel}_${randomUUID()}` };
  },
};
