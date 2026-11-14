export type MessageStatus = 'queued' | 'sent' | 'delivered' | 'read' | 'failed';

export interface Contact {
  id: string;
  locationId: string;
  name: string | null;
  phone: string | null;
  email: string | null;
  createdAt: Date;
}

export interface Conversation {
  id: string;
  locationId: string;
  contactId: string;
  status: 'open' | 'closed';
  assignedTo: string | null;
  unreadCount: number;
  lastMessageAt: Date;
  lastMessagePreview: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface Message {
  id: string;
  conversationId: string;
  locationId: string;
  direction: 'inbound' | 'outbound';
  channel: string;
  body: string;
  status: MessageStatus | null;
  providerMessageId: string | null;
  sentAt: Date;
  attempts: number;
  lastError: string | null;
  createdAt: Date;
}
