-- Contacts: a person within a location. phone/email are identity columns, each unique per location.
CREATE TABLE contacts (
  id          uuid PRIMARY KEY DEFAULT uuidv7(),
  location_id text NOT NULL,
  name        text,
  phone       text,                       -- E.164, e.g. +919876543210
  email       text,                       -- lower(trim())
  created_at  timestamptz NOT NULL DEFAULT now(),
  CHECK (phone IS NOT NULL OR email IS NOT NULL)
);
CREATE UNIQUE INDEX contacts_loc_phone ON contacts (location_id, phone) WHERE phone IS NOT NULL;
CREATE UNIQUE INDEX contacts_loc_email ON contacts (location_id, email) WHERE email IS NOT NULL;

-- Conversations: exactly one per (location, contact). Created by its first message.
CREATE TABLE conversations (
  id                   uuid PRIMARY KEY DEFAULT uuidv7(),
  location_id          text NOT NULL,
  contact_id           uuid NOT NULL REFERENCES contacts(id),
  status               text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
  assigned_to          text,
  unread_count         int  NOT NULL DEFAULT 0 CHECK (unread_count >= 0),
  last_message_at      timestamptz(3) NOT NULL, -- ms precision = JS Date precision, so cursors round-trip exactly
  last_message_preview text,
  created_at           timestamptz NOT NULL DEFAULT now(),
  updated_at           timestamptz NOT NULL DEFAULT now(),
  UNIQUE (location_id, contact_id)
);
-- Inbox listing (keyset on last_message_at DESC, id DESC): unfiltered + each filter.
CREATE INDEX conversations_inbox          ON conversations (location_id, last_message_at DESC, id DESC);
CREATE INDEX conversations_inbox_status   ON conversations (location_id, status, last_message_at DESC, id DESC);
CREATE INDEX conversations_inbox_assignee ON conversations (location_id, assigned_to, last_message_at DESC, id DESC);

-- Messages. channel is validated by the app's channel registry (no CHECK, so adding a channel needs no migration).
CREATE TABLE messages (
  id                  uuid PRIMARY KEY DEFAULT uuidv7(),
  conversation_id     uuid NOT NULL REFERENCES conversations(id),
  location_id         text NOT NULL,      -- denormalized for search + realtime routing
  direction           text NOT NULL CHECK (direction IN ('inbound', 'outbound')),
  channel             text NOT NULL,
  body                text NOT NULL,
  status              text CHECK (status IN ('queued', 'sent', 'delivered', 'read', 'failed')), -- NULL for inbound
  provider_message_id text,
  sent_at             timestamptz(3) NOT NULL, -- ms precision (cursor-safe); provider time (inbound) / creation time (outbound)
  attempts            int  NOT NULL DEFAULT 0,
  last_error          text,
  created_at          timestamptz NOT NULL DEFAULT now(),
  search              tsvector GENERATED ALWAYS AS (to_tsvector('simple', body)) STORED
);
CREATE UNIQUE INDEX messages_provider_id ON messages (provider_message_id) WHERE provider_message_id IS NOT NULL;
CREATE INDEX messages_thread ON messages (conversation_id, sent_at, id);
-- Search scoped to a location: btree_gin lets one GIN index cover (location_id, search).
CREATE EXTENSION IF NOT EXISTS btree_gin;
CREATE INDEX messages_search ON messages USING gin (location_id, search);

-- Status callbacks that arrived before we knew which message the providerMessageId belongs to.
CREATE TABLE pending_status_events (
  provider_message_id text NOT NULL,
  status              text NOT NULL,
  occurred_at         timestamptz NOT NULL,
  received_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (provider_message_id, status)
);

-- Status order for "never move backwards". failed is terminal and highest.
CREATE FUNCTION status_rank(s text) RETURNS int IMMUTABLE LANGUAGE sql AS $$
  SELECT CASE s WHEN 'queued' THEN 0 WHEN 'sent' THEN 1 WHEN 'delivered' THEN 2
                WHEN 'read' THEN 3 WHEN 'failed' THEN 4 END
$$;
