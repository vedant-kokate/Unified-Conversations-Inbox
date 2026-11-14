import { parsePhoneNumberFromString, type CountryCode } from 'libphonenumber-js';
import { z } from 'zod';
import { config } from '../config.js';
import { HttpError } from '../errors.js';

/** Any phone format ("+91 98765 43210", "whatsapp:+919876543210") -> E.164 ("+919876543210"). */
export function normalizePhone(raw: string): string {
  const phone = parsePhoneNumberFromString(raw.replace(/^whatsapp:/i, ''), config.DEFAULT_COUNTRY as CountryCode);
  if (!phone?.isValid()) throw new HttpError(400, `Invalid phone number: ${raw}`);
  return phone.number;
}

export function normalizeEmail(raw: string): string {
  const email = raw.trim().toLowerCase();
  if (!z.email().safeParse(email).success) throw new HttpError(400, `Invalid email: ${raw}`);
  return email;
}
