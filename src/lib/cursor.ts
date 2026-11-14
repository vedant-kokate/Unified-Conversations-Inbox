import { z } from 'zod';
import { HttpError } from '../errors.js';

/** Opaque keyset cursor: the sort key (timestamp, id) of the last row on a page. Nothing is stored server-side. */
export const encodeCursor = (t: Date, id: string) =>
  Buffer.from(JSON.stringify({ t: t.toISOString(), id })).toString('base64url');

const Cursor = z.object({ t: z.iso.datetime(), id: z.uuid() });

export function decodeCursor(cursor: string) {
  try {
    const { t, id } = Cursor.parse(JSON.parse(Buffer.from(cursor, 'base64url').toString()));
    return { t: new Date(t), id };
  } catch {
    throw new HttpError(400, 'Invalid cursor');
  }
}

export const Limit = z.coerce.number().int().min(1).max(100).default(20);
