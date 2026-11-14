// Usage: npm run token -- <locationId> [agentId]
import { signToken } from '../src/auth.js';

const [locationId = 'loc_1', agentId = 'agent_1'] = process.argv.slice(2);
console.log(signToken({ agentId, locationId }));
