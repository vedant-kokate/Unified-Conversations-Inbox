import { normalizeEmail, normalizePhone } from './lib/normalize.js';

/** Contact column a channel identifies people by. */
export type Identity = 'phone' | 'email';

/**
 * The ONLY place that knows about specific channels. Everything else goes through channels[name].
 * Adding a channel that uses an existing identity (e.g. RCS -> phone) is one line here.
 */
export const channels = {
  sms: { identity: 'phone', normalize: normalizePhone },
  whatsapp: { identity: 'phone', normalize: normalizePhone },
  email: { identity: 'email', normalize: normalizeEmail },
} as const satisfies Record<string, { identity: Identity; normalize: (raw: string) => string }>;

export type ChannelName = keyof typeof channels;
export const channelNames = Object.keys(channels) as [ChannelName, ...ChannelName[]];
