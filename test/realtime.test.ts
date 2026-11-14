import type { AddressInfo } from 'node:net';
import { io as connectClient, type Socket } from 'socket.io-client';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { buildApp } from '../src/app.js';
import { signToken } from '../src/auth.js';
import { auth, inboundPayload, insertOutbound, postInbound, postStatus, useApp } from './helpers.js';

const app = useApp();
const urlOf = (a: typeof app) => `http://127.0.0.1:${(a.server.address() as AddressInfo).port}`;
beforeAll(() => app.listen({ port: 0, host: '127.0.0.1' }));

const clients: Socket[] = [];
afterEach(() => clients.splice(0).forEach((c) => c.disconnect()));

type Event = { event: string; payload: any };
function connect(locationId: string, agentId = 'agent_1', url = urlOf(app)) {
  const socket = connectClient(url, {
    auth: { token: signToken({ agentId, locationId }) },
    transports: ['websocket'],
    forceNew: true,
  });
  clients.push(socket);
  const events: Event[] = [];
  socket.onAny((event, payload) => events.push({ event, payload }));
  return new Promise<{ socket: Socket; events: Event[] }>((resolve, reject) => {
    socket.on('connect', () => resolve({ socket, events }));
    socket.on('connect_error', reject);
  });
}
const names = (events: Event[]) => events.map((e) => e.event);
const settle = () => new Promise((r) => setTimeout(r, 150));

describe('realtime (Socket.IO)', () => {
  it('[W12] pushes new messages to agents of the same location only', async () => {
    const loc1 = await connect('loc_1');
    const loc2 = await connect('loc_2');
    await postInbound(app, { locationId: 'loc_1', body: 'Is the offer still valid?' });

    await vi.waitFor(() => expect(names(loc1.events)).toEqual(['message.created', 'conversation.updated']));
    expect(loc1.events[0]!.payload).toMatchObject({ body: 'Is the offer still valid?', locationId: 'loc_1' });
    expect(loc1.events[1]!.payload).toMatchObject({ unreadCount: 1 });
    await settle();
    expect(loc2.events).toEqual([]);
  });

  it('pushes status changes, and conversation updates from read/patch', async () => {
    const id = await insertOutbound(app, 'WA_rt');
    const loc1 = await connect('loc_1');
    await postStatus(app, 'WA_rt', 'delivered');
    await vi.waitFor(() => expect(loc1.events).toContainEqual({ event: 'message.status_updated', payload: expect.objectContaining({ id, status: 'delivered' }) }));

    const { conversationId } = loc1.events[0]!.payload;
    await app.inject({ method: 'PATCH', url: `/conversations/${conversationId}`, headers: auth(), payload: { status: 'closed' } });
    await vi.waitFor(() => expect(loc1.events).toContainEqual({ event: 'conversation.updated', payload: expect.objectContaining({ status: 'closed' }) }));
  });

  it('rejects connections without a valid token', async () => {
    const socket = connectClient(urlOf(app), { auth: { token: 'forged' }, transports: ['websocket'], forceNew: true });
    clients.push(socket);
    const err = await new Promise<Error>((resolve) => socket.on('connect_error', resolve));
    expect(err.message).toBe('Unauthorized');
  });

  it('(bonus) relays typing indicators to other agents of the same location only', async () => {
    const typer = await connect('loc_1', 'agent_1');
    const colleague = await connect('loc_1', 'agent_2');
    const outsider = await connect('loc_2', 'agent_3');
    const conversationId = (await postInbound(app)).json().conversationId;
    await vi.waitFor(() => expect(colleague.events).toHaveLength(2));

    typer.socket.emit('typing', { conversationId, isTyping: true });
    await vi.waitFor(() =>
      expect(colleague.events.at(-1)).toEqual({ event: 'typing', payload: { conversationId, isTyping: true, agentId: 'agent_1' } }),
    );
    await settle();
    expect(names(typer.events)).not.toContain('typing');
    expect(outsider.events).toEqual([]);
  });

  // Last: building a second app replaces the module-level emitter.
  it('fans out across server instances through Redis', async () => {
    const onInstanceA = await connect('loc_1');
    const instanceB = buildApp(); // emits now go through instance B's Socket.IO server
    await instanceB.listen({ port: 0, host: '127.0.0.1' });
    try {
      await instanceB.inject({ method: 'POST', url: '/webhooks/inbound', payload: inboundPayload() });
      await vi.waitFor(() => expect(names(onInstanceA.events)).toContain('message.created'));
    } finally {
      await instanceB.close();
    }
  });
});
